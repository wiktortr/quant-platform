//! Bounded REST adapter. All engine operations and encoding run on blocking workers.
mod candles;
pub mod ingest;
use crate::{Config, inspect};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{StatusCode, header},
    response::Response,
};
use market_protocol::{wire::ProjectedTrade, *};
use market_storage::{
    EngineConfig, Registration, StorageEngine, StorageError,
    inspection::{InspectionSnapshot, MemoryLease},
    query::{Column, Projection, Query},
};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::hash_map::RandomState,
    hash::{BuildHasher, Hash},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
pub(crate) mod metadata;
#[derive(Default)]
struct Metrics {
    requests: AtomicU64,
    errors: AtomicU64,
    accepted: AtomicU64,
    rejected: AtomicU64,
    rows: AtomicU64,
    micros: AtomicU64,
    buckets: [AtomicU64; 5],
}
pub(crate) struct AppState {
    jobs: candles::Jobs,
    rebuild: Arc<Semaphore>,
    pub(crate) engine: StorageEngine,
    pub(crate) config: Config,
    metadata: Option<metadata::Control>,
    requests: Arc<Semaphore>,
    queries: Arc<Semaphore>,
    flush: Arc<Semaphore>,
    pub(crate) ready: AtomicBool,
    degraded: AtomicBool,
    started: Instant,
    pub(crate) events: Arc<crate::events::EventMetrics>,
    ingest: ingest::Counters,
    metrics: Metrics,
    secret: RandomState,
    _network: MemoryLease,
}
pub struct Application {
    pub(crate) state: Arc<AppState>,
}
struct Guard {
    _permit: OwnedSemaphorePermit,
    _memory: MemoryLease,
}
struct LeasedBytes {
    bytes: Vec<u8>,
    _guard: Arc<Guard>,
}
impl AsRef<[u8]> for LeasedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
#[derive(Debug)]
pub(crate) struct Failure {
    status: StatusCode,
    body: Box<ErrorResponse>,
}
impl Failure {
    fn new(status: StatusCode, code: &str, message: &str) -> Self {
        Self {
            status,
            body: Box::new(ErrorResponse::new(
                code,
                message,
                matches!(status.as_u16(), 429 | 503 | 507),
            )),
        }
    }
    fn invalid(code: &str) -> Self {
        Self::new(StatusCode::BAD_REQUEST, code, "Invalid request")
    }
    fn limit() -> Self {
        Self::new(
            StatusCode::TOO_MANY_REQUESTS,
            "BACKPRESSURE",
            "Resource capacity exceeded",
        )
    }
    fn unavailable() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "ENGINE_UNAVAILABLE",
            "Engine unavailable",
        )
    }
    fn response(self) -> Response {
        let bytes = bounded_json(&self.body, 1024).unwrap_or_default();
        Response::builder()
            .status(self.status)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(bytes))
            .unwrap_or_else(|_| Response::new(Body::empty()))
    }
}
impl From<StorageError> for Failure {
    fn from(e: StorageError) -> Self {
        match e {
            StorageError::Invalid(code)
                if code.bytes().all(|v| v.is_ascii_uppercase() || v == b'_') =>
            {
                candles::failure(code)
            }
            StorageError::Overflow => candles::failure("NUMERIC_OVERFLOW"),
            StorageError::Limit("event batch too large") => Self::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "BATCH_TOO_LARGE",
                "Event batch too large",
            ),
            StorageError::UnknownInstrument(_) => Self::new(
                StatusCode::NOT_FOUND,
                "INSTRUMENT_NOT_FOUND",
                "Instrument not found",
            ),
            StorageError::MetadataConflict(_) => Self::new(
                StatusCode::CONFLICT,
                "METADATA_CONFLICT",
                "Instrument scales are immutable",
            ),
            StorageError::CursorStale => {
                Self::new(StatusCode::CONFLICT, "CURSOR_STALE", "Restart pagination")
            }
            StorageError::InvalidCursor => Self::invalid("INVALID_CURSOR"),
            StorageError::OutsideRetention => Self::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "DATA_OUTSIDE_RETENTION",
                "Trade outside retention window",
            ),
            StorageError::Limit(_) | StorageError::Allocation => Self::limit(),
            StorageError::Corrupt(_) => Self::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "CORRUPTED_SEGMENT",
                "Stored data failed validation",
            ),
            StorageError::Domain(_) => Self::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "INVALID_TRADE",
                "Invalid trade",
            ),
            StorageError::ShuttingDown => Self::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "SHUTTING_DOWN",
                "Server shutting down",
            ),
            StorageError::Unavailable => Self::unavailable(),
            StorageError::Io(e) if e.kind() == std::io::ErrorKind::StorageFull => Self::new(
                StatusCode::INSUFFICIENT_STORAGE,
                "INSUFFICIENT_STORAGE",
                "Storage capacity exceeded",
            ),
            _ => Self::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "STORAGE_IO_ERROR",
                "Storage operation failed",
            ),
        }
    }
}
impl Application {
    /// Call on a blocking worker: initialization validates/reconstructs local files.
    pub fn open(
        config: Config,
        central: Option<market_metadata::Pool>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        config.validate()?;
        if config.server.max_request_bytes < 256 || config.server.max_response_bytes < 1024 {
            return Err("HTTP byte limits cannot fit a request/error envelope".into());
        }
        let count = usize::try_from(config.server.max_concurrent_requests)?;
        let queries = usize::try_from(config.server.max_concurrent_queries)?;
        if count > Semaphore::MAX_PERMITS || queries > Semaphore::MAX_PERMITS {
            return Err("HTTP concurrency exceeds semaphore bounds".into());
        }
        let (metadata, snapshot) = match central {
            Some(pool) => {
                let (control, snapshot) = metadata::Control::bootstrap(pool, &config)?;
                (Some(control), Some(snapshot))
            }
            None => (None, None),
        };
        let engine = StorageEngine::open_registry(
            EngineConfig {
                storage: config.storage.clone(),
                trades: config.datasets.trades.clone(),
                max_batch_rows: usize::try_from(config.server.max_batch_rows)?,
                queue_capacity: usize::try_from(config.maintenance.max_pending_tasks)?,
            },
            config.maintenance.clone(),
            config.datasets.candles.clone(),
            None,
            snapshot,
        )?;
        let network = engine.reserve_memory(
            count
                .checked_mul(2 * 1_048_576 + 65_536)
                .and_then(|n| n.checked_add(2 * 1_048_576))
                .ok_or("connection memory overflow")?,
        )?;
        let probe = (config.server.max_request_bytes as usize)
            .checked_mul(4)
            .and_then(|n| {
                (config.server.max_response_bytes as usize)
                    .checked_mul(3)
                    .and_then(|b| n.checked_add(b))
            })
            .and_then(|n| n.checked_add(8192))
            .ok_or("HTTP memory overflow")?;
        drop(engine.reserve_memory(probe)?);
        if let Some(control) = &metadata {
            control.finish_start(&engine)?;
        }
        Ok(Self {
            state: Arc::new(AppState {
                jobs: Default::default(),
                rebuild: Arc::new(Semaphore::new(config.datasets.candles.rebuild_workers)),
                engine,
                config,
                metadata,
                requests: Arc::new(Semaphore::new(count)),
                queries: Arc::new(Semaphore::new(queries)),
                flush: Arc::new(Semaphore::new(1)),
                ready: AtomicBool::new(true),
                degraded: AtomicBool::new(false),
                started: Instant::now(),
                events: Arc::default(),
                ingest: Default::default(),
                metrics: Metrics::default(),
                secret: RandomState::new(),
                _network: network,
            }),
        })
    }
    pub fn router(&self) -> Router {
        Router::new()
            .fallback(dispatch)
            .with_state(Arc::clone(&self.state))
    }
    pub async fn shutdown(self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.state.ready.store(false, Ordering::Release);
        let deadline =
            Instant::now() + Duration::from_nanos(self.state.config.storage.shutdown_timeout.get());
        while Arc::strong_count(&self.state) > 1 {
            if Instant::now() > deadline {
                return Err("HTTP work did not drain before shutdown deadline".into());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let state = Arc::try_unwrap(self.state).map_err(|_| "HTTP state still shared")?;
        tokio::task::spawn_blocking(move || state.engine.shutdown()).await??;
        Ok(())
    }
}
fn encoded<T: Serialize>(
    state: &AppState,
    guard: Arc<Guard>,
    status: StatusCode,
    value: &T,
) -> Result<Response, Failure> {
    let bytes =
        bounded_json(value, state.config.server.max_response_bytes as usize).map_err(|_| {
            Failure::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "RESPONSE_TOO_LARGE",
                "Response exceeds byte limit",
            )
        })?;
    let bytes = bytes::Bytes::from_owner(LeasedBytes {
        bytes,
        _guard: guard,
    });
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(bytes))
        .map_err(|_| Failure::unavailable())
}
async fn dispatch(State(state): State<Arc<AppState>>, request: Request) -> Response {
    let started = Instant::now();
    state.metrics.requests.fetch_add(1, Ordering::Relaxed);
    let result = admit(Arc::clone(&state), request).await;
    let response = match result {
        Ok(response) => response,
        Err(failure) => failure.response(),
    };
    if response.status().is_server_error() || response.status().is_client_error() {
        state.metrics.errors.fetch_add(1, Ordering::Relaxed);
    }
    let micros = started.elapsed().as_micros().min(u128::from(u64::MAX)) as u64;
    state.metrics.micros.fetch_add(micros, Ordering::Relaxed);
    for (bucket, bound) in
        state
            .metrics
            .buckets
            .iter()
            .zip([1000, 10_000, 100_000, 1_000_000, u64::MAX])
    {
        if micros <= bound {
            bucket.fetch_add(1, Ordering::Relaxed);
        }
    }
    response
}
async fn admit(state: Arc<AppState>, request: Request) -> Result<Response, Failure> {
    if let Some(host) = request.headers().get(header::HOST) {
        let authority = host
            .to_str()
            .ok()
            .and_then(|v| v.parse::<axum::http::uri::Authority>().ok())
            .ok_or_else(|| Failure::invalid("INVALID_HOST"))?;
        if !matches!(
            authority.host(),
            "localhost" | "127.0.0.1" | "[::1]" | "market-data-server"
        ) && authority.host() != state.config.server.host
        {
            return Err(Failure::new(
                StatusCode::FORBIDDEN,
                "INVALID_HOST",
                "Host not allowed",
            ));
        }
    }
    if request.method() != axum::http::Method::GET && request.headers().contains_key(header::ORIGIN)
    {
        return Err(Failure::new(
            StatusCode::FORBIDDEN,
            "INVALID_ORIGIN",
            "Browser writes disabled",
        ));
    }
    if request.uri().to_string().len() > 8192 {
        return Err(Failure::invalid("INVALID_REQUEST"));
    }
    let permit = Arc::clone(&state.requests)
        .try_acquire_owned()
        .map_err(|_| Failure::limit())?;
    let declared = match request.headers().get(header::CONTENT_LENGTH) {
        Some(h) => h
            .to_str()
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .ok_or_else(|| Failure::invalid("INVALID_REQUEST"))?,
        None => {
            if request.method() == axum::http::Method::GET {
                0
            } else {
                state.config.server.max_request_bytes as usize
            }
        }
    };
    let max = state.config.server.max_request_bytes as usize;
    if declared > max {
        return Err(Failure::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "REQUEST_TOO_LARGE",
            "Request exceeds byte limit",
        ));
    }
    let charge = declared
        .checked_mul(4)
        .and_then(|n| {
            n.checked_add((state.config.server.max_response_bytes as usize).checked_mul(3)?)
        })
        .and_then(|n| n.checked_add(8192))
        .ok_or_else(Failure::limit)?;
    let guard = Arc::new(Guard {
        _permit: permit,
        _memory: state.engine.reserve_memory(charge).map_err(Failure::from)?,
    });
    let timeout = Duration::from_nanos(state.config.server.request_timeout.get());
    let operation = async {
        let (parts, body) = request.into_parts();
        if matches!(
            parts.method,
            axum::http::Method::POST | axum::http::Method::PUT | axum::http::Method::PATCH
        ) && parts.headers.get(header::CONTENT_TYPE).is_none_or(|h| {
            h.to_str()
                .ok()
                .is_none_or(|v| v.split(';').next() != Some("application/json"))
        }) {
            return Err(Failure::new(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "INVALID_REQUEST",
                "Content-Type must be application/json",
            ));
        }
        let bytes = to_bytes(body, declared.min(max)).await.map_err(|_| {
            Failure::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "REQUEST_TOO_LARGE",
                "Request exceeds byte limit",
            )
        })?;
        let is_query = parts.method == axum::http::Method::GET
            && (parts.uri.path().starts_with("/api/v1/trades/")
                || parts.uri.path().contains("/candles/"));
        let query_permit = if is_query {
            Some(
                Arc::clone(&state.queries)
                    .try_acquire_owned()
                    .map_err(|_| Failure::limit())?,
            )
        } else {
            None
        };
        let flush_permit = if parts.uri.path() == "/api/v1/storage/flush" {
            Some(
                Arc::clone(&state.flush)
                    .try_acquire_owned()
                    .map_err(|_| Failure::limit())?,
            )
        } else {
            None
        };
        let state = Arc::clone(&state);
        let guard = Arc::clone(&guard);
        tokio::task::spawn_blocking(move || {
            let _query = query_permit;
            let _flush = flush_permit;
            handle(
                &state,
                guard,
                parts.method.as_str(),
                parts.uri.path(),
                parts.uri.query(),
                parts
                    .headers
                    .get(if parts.uri.path() == "/api/v1/sync/jobs" {
                        "idempotency-key"
                    } else {
                        "if-match"
                    })
                    .and_then(|v| v.to_str().ok()),
                &bytes,
            )
        })
        .await
        .map_err(|_| Failure::unavailable())?
    };
    tokio::time::timeout(timeout, operation)
        .await
        .map_err(|_| Failure::unavailable())?
}
#[derive(Default, serde::Deserialize, Debug)]
#[serde(deny_unknown_fields)]
struct Params {
    from: Option<String>,
    to: Option<String>,
    columns: Option<String>,
    limit: Option<usize>,
    cursor: Option<String>,
    partition: Option<String>,
    state: Option<String>,
    compression_state: Option<String>,
    compressed: Option<bool>,
}
fn params(raw: Option<&str>) -> Result<Params, Failure> {
    serde_urlencoded::from_str(raw.unwrap_or_default())
        .map_err(|_| Failure::invalid("INVALID_REQUEST"))
}
fn integer(value: &str) -> Result<i64, Failure> {
    value
        .parse()
        .map_err(|_| Failure::invalid("INVALID_TIMESTAMP"))
}
fn id(value: &str) -> Result<market_types::InstrumentId, Failure> {
    value.parse().map_err(|_| Failure::invalid("INVALID_UUID"))
}
fn json_body<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, Failure> {
    serde_json::from_slice(bytes).map_err(|_| Failure::invalid("INVALID_REQUEST"))
}
fn handle(
    state: &Arc<AppState>,
    guard: Arc<Guard>,
    method: &str,
    path: &str,
    raw: Option<&str>,
    tag: Option<&str>,
    body: &[u8],
) -> Result<Response, Failure> {
    if let Some(control) = &state.metadata
        && let Some(result) = control.route(state, &guard, method, path, raw, tag, body)
    {
        return result;
    }
    let _read = if method == "GET"
        && let Some(uid) = path
            .strip_prefix("/api/v1/trades/")
            .or_else(|| path.strip_prefix("/api/v1/candles/"))
        && !uid.contains('/')
    {
        metadata::access(state, id(uid)?, false)?
    } else {
        None
    };
    if path.starts_with("/api/v1/")
        && (path.split('/').any(|p| p == "candles") || path.ends_with("/coverage"))
    {
        if !state.ready.load(Ordering::Acquire) {
            return Err(Failure::unavailable());
        }
        return candles::route(state, guard, method, path, raw, body, tag);
    }
    let allowed: &[&str] = if path == "/api/v1/instruments" {
        &["limit", "cursor"]
    } else if path.starts_with("/api/v1/trades/") {
        &["from", "to", "columns", "limit", "cursor"]
    } else if path.ends_with("/segments") {
        &[
            "from",
            "to",
            "partition",
            "state",
            "compression_state",
            "compressed",
            "limit",
            "cursor",
        ]
    } else if path.ends_with("/partitions") {
        &["from", "to", "limit", "cursor"]
    } else {
        &[]
    };
    if let Some(raw) = raw {
        if !raw.is_empty() && raw.bytes().filter(|b| *b == b'&').count() + 1 > allowed.len() {
            return Err(Failure::invalid("INVALID_REQUEST"));
        }
        let pairs: Vec<(String, String)> =
            serde_urlencoded::from_str(raw).map_err(|_| Failure::invalid("INVALID_REQUEST"))?;
        let mut keys = std::collections::BTreeSet::new();
        if pairs
            .iter()
            .any(|(key, _)| !allowed.contains(&key.as_str()) || !keys.insert(key))
        {
            return Err(Failure::invalid("INVALID_REQUEST"));
        }
    }
    let p = params(raw)?;
    if path == "/health/live" && method == "GET" {
        return encoded(state, guard, StatusCode::OK, &json!({"status":"live"}));
    }
    if path == "/health/ready" && method == "GET" {
        let stats = state.engine.stats().map_err(Failure::from)?;
        let ready = state.ready.load(Ordering::Acquire)
            && !state.degraded.load(Ordering::Acquire)
            && stats.failure.is_none();
        return encoded(
            state,
            guard,
            if ready {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            },
            &json!({"status":if ready{"ready"}else{"unavailable"}}),
        );
    }
    if !state.ready.load(Ordering::Acquire) {
        return Err(Failure::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "SHUTTING_DOWN",
            "Server shutting down",
        ));
    }
    if path == "/openapi.json" && method == "GET" {
        let document = include_bytes!("../../../docs/openapi.json");
        if document.len() > state.config.server.max_response_bytes as usize {
            return Err(Failure::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "RESPONSE_TOO_LARGE",
                "Response exceeds byte limit",
            ));
        }
        return Response::builder()
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(bytes::Bytes::from_owner(LeasedBytes {
                bytes: document.to_vec(),
                _guard: guard,
            })))
            .map_err(|_| Failure::unavailable());
    }
    if path == "/metrics" && method == "GET" {
        if !state.config.metrics.enabled {
            return Err(Failure::new(
                StatusCode::NOT_FOUND,
                "NOT_FOUND",
                "Endpoint not found",
            ));
        }
        return metrics(state, guard);
    }
    if path.split('/').count() > 11 {
        return Err(Failure::new(
            StatusCode::NOT_FOUND,
            "NOT_FOUND",
            "Endpoint not found",
        ));
    }
    let pieces = path
        .strip_prefix("/api/v1/")
        .ok_or_else(|| Failure::new(StatusCode::NOT_FOUND, "NOT_FOUND", "Endpoint not found"))?
        .split('/')
        .collect::<Vec<_>>();
    match (method, pieces.as_slice()) {
        ("POST", ["instruments"]) => {
            let (command, settings) = candles::registration(state, body)?;
            let metadata =
                market_types::InstrumentMetadata::try_from(command.clone()).map_err(|error| {
                    Failure::invalid(
                        if matches!(error, market_types::DomainError::InvalidScale) {
                            "INVALID_SCALE"
                        } else {
                            "INVALID_UUID"
                        },
                    )
                })?;
            let registration = if let Some(control) = &state.metadata {
                control.register(state, metadata, settings)?
            } else {
                match settings {
                    Some(cfg) => state.engine.register_with_candles(metadata, cfg)?,
                    None => state.engine.register_instrument(metadata)?,
                }
            };
            let mut response = encoded(
                state,
                guard,
                if registration == Registration::Created {
                    StatusCode::CREATED
                } else {
                    StatusCode::OK
                },
                &command,
            )?;
            if registration == Registration::Created {
                response.headers_mut().insert(
                    header::LOCATION,
                    format!("/api/v1/instruments/{}", command.uuid)
                        .parse()
                        .map_err(|_| Failure::unavailable())?,
                );
            }
            Ok(response)
        }
        ("GET", ["instruments", uuid]) => candles::detail(state, guard, uuid),
        ("POST", ["ingest", "trades"]) => {
            let (code, ack) = ingest::receive(state, body);
            encoded(state, guard, code, &ack)
        }
        ("GET", ["storage", "ingest", "stats"]) => {
            encoded(state, guard, StatusCode::OK, &state.ingest.stats(state))
        }
        ("POST", ["trades"]) => write(state, guard, body),
        ("GET", ["trades", uuid]) => query(state, guard, id(uuid)?, p),
        ("POST", ["storage", "flush"]) => {
            let scope: Flush = json_body(body)?;
            if let Some(uuid) = scope.instrument_id {
                state.engine.flush_instrument(id(&uuid)?)
            } else {
                state.engine.flush()
            }
            .map_err(Failure::from)?;
            encoded(
                state,
                guard,
                StatusCode::OK,
                &json!({"status":"flushed","sync_on_flush":state.config.storage.sync_on_flush}),
            )
        }
        ("GET", ["storage", "datasets"]) => encoded(
            state,
            guard,
            StatusCode::OK,
            &json!({"items":[{"name":"trades","layout_version":1,"schema_version":2},{"name":"candles","layout_version":1,"schema_version":1}]}),
        ),
        ("GET", _) => inspection(state, guard, pieces.as_slice(), p, raw.unwrap_or_default()),
        _ => Err(Failure::new(
            StatusCode::METHOD_NOT_ALLOWED,
            "METHOD_NOT_ALLOWED",
            "Method not allowed",
        )),
    }
}
fn write(state: &AppState, guard: Arc<Guard>, body: &[u8]) -> Result<Response, Failure> {
    let command: WriteTrades = json_body(body)?;
    let id = id(&command.instrument_id)?;
    let _access = metadata::access(state, id, true)?;
    let total = command.trades.len();
    if total > state.config.server.max_batch_rows as usize {
        return Err(Failure::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "BATCH_TOO_LARGE",
            "Batch row limit exceeded",
        ));
    }
    let rows = command
        .trades
        .into_iter()
        .map(|t| t.into_trade(state.config.datasets.trades.max_trade_id_bytes as usize))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| {
            state
                .metrics
                .rejected
                .fetch_add(total as u64, Ordering::Relaxed);
            Failure::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "INVALID_TRADE",
                "Invalid trade",
            )
        })?;
    match state.engine.append_trades(id, &rows) {
        Ok(accepted) => {
            state
                .metrics
                .accepted
                .fetch_add(accepted as u64, Ordering::Relaxed);
            encoded(
                state,
                guard,
                StatusCode::OK,
                &WriteResult {
                    accepted,
                    rejected: 0,
                    durability: "buffered".into(),
                },
            )
        }
        Err(StorageError::PartialWrite { accepted, source }) => {
            state
                .metrics
                .accepted
                .fetch_add(accepted as u64, Ordering::Relaxed);
            state
                .metrics
                .rejected
                .fetch_add(total.saturating_sub(accepted) as u64, Ordering::Relaxed);
            let error = partial_failure(accepted, total, *source);
            Err(error)
        }
        Err(error) => {
            state
                .metrics
                .rejected
                .fetch_add(total as u64, Ordering::Relaxed);
            Err(Failure::from(error))
        }
    }
}
fn partial_failure(accepted: usize, total: usize, source: StorageError) -> Failure {
    let Some(rejected) = total.checked_sub(accepted) else {
        return Failure::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "STORAGE_IO_ERROR",
            "Invalid write result",
        );
    };
    let mut error = Failure::from(source);
    error.status = StatusCode::INTERNAL_SERVER_ERROR;
    error.body.error.code = "PARTIAL_WRITE".into();
    error.body.accepted = Some(accepted);
    error.body.rejected = Some(rejected);
    error.body.accepted_ranges = Some(if accepted > 0 {
        vec![AcceptedRange {
            start: 0,
            end: accepted,
        }]
    } else {
        Vec::new()
    });
    error
}
fn query(
    state: &AppState,
    guard: Arc<Guard>,
    id: market_types::InstrumentId,
    p: Params,
) -> Result<Response, Failure> {
    let from = integer(
        p.from
            .as_deref()
            .ok_or_else(|| Failure::invalid("INVALID_TIME_RANGE"))?,
    )?;
    let to = integer(
        p.to.as_deref()
            .ok_or_else(|| Failure::invalid("INVALID_TIME_RANGE"))?,
    )?;
    if from >= to {
        return Err(Failure::invalid("INVALID_TIME_RANGE"));
    }
    let limit = p
        .limit
        .unwrap_or(state.config.server.default_query_rows as usize);
    if limit == 0 || limit > state.config.server.max_query_rows as usize {
        return Err(Failure::invalid("INVALID_LIMIT"));
    }
    let names = p
        .columns
        .unwrap_or_else(|| "exchange_ts,receive_ts,price,quantity,side,trade_id".into())
        .split(',')
        .map(String::from)
        .collect::<Vec<_>>();
    let columns = names
        .iter()
        .map(|s| match s.as_str() {
            "exchange_ts" => Ok(Column::ExchangeTs),
            "receive_ts" => Ok(Column::ReceiveTs),
            "price" => Ok(Column::Price),
            "quantity" => Ok(Column::Quantity),
            "side" => Ok(Column::Side),
            "trade_id" => Ok(Column::TradeId),
            "trade_type" => Ok(Column::TradeType),
            "sequence_id" => Ok(Column::SequenceId),
            _ => Err(Failure::invalid("INVALID_COLUMNS")),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let projection = Projection::new(&columns).map_err(|_| Failure::invalid("INVALID_COLUMNS"))?;
    let q = Query {
        from,
        to,
        columns: projection,
        limit,
        max_bytes: state.config.server.max_response_bytes as usize,
        cursor: p
            .cursor
            .map(|s| s.parse())
            .transpose()
            .map_err(|_| Failure::invalid("INVALID_CURSOR"))?,
    };
    let page = state.engine.scan_trades(id, q).map_err(|e| {
        if matches!(e, StorageError::Corrupt(_)) {
            state.degraded.store(true, Ordering::Release);
        }
        Failure::from(e)
    })?;
    let rows = page
        .rows
        .iter()
        .map(|r| ProjectedTrade {
            exchange_ts: r.exchange_ts.map(Decimal),
            receive_ts: r.receive_ts.map(Decimal),
            price: r.price.map(Decimal),
            quantity: r.quantity.map(Decimal),
            side: r.side.map(Side::from),
            trade_id: r.trade_id.clone(),
            trade_type: projection
                .contains(Column::TradeType)
                .then(|| r.execution.trade_type.label().to_string()),
            sequence_id: projection
                .contains(Column::SequenceId)
                .then(|| r.execution.sequence_id.map(Counter)),
        })
        .collect::<Vec<_>>();
    state
        .metrics
        .rows
        .fetch_add(rows.len() as u64, Ordering::Relaxed);
    encoded(
        state,
        guard,
        StatusCode::OK,
        &TradePage {
            instrument_id: id.to_string(),
            count: rows.len(),
            columns: names,
            trades: rows,
            next_cursor: page.next_cursor.as_ref().map(|c| c.as_str().into()),
        },
    )
}
fn fingerprint(state: &AppState, view: &InspectionSnapshot) -> u64 {
    let mut hash = state.secret.build_hasher();
    view.revision.hash(&mut hash);
    for s in &view.segments {
        s.instrument.hash(&mut hash);
        s.sequence.hash(&mut hash);
        s.metadata.generation.hash(&mut hash);
        s.compression_state.hash(&mut hash);
        s.corrupted.hash(&mut hash);
    }
    std::hash::Hasher::finish(&hash)
}
fn page_cursor(state: &AppState, binding: &str, revision: u64, offset: usize) -> String {
    let tag = state.secret.hash_one((binding, revision, offset));
    format!("{revision:016x}{offset:016x}{tag:016x}")
}
fn offset_cursor(
    state: &AppState,
    binding: &str,
    revision: u64,
    cursor: Option<&str>,
) -> Result<usize, Failure> {
    let Some(s) = cursor else {
        return Ok(0);
    };
    if s.len() != 48
        || !s
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(Failure::invalid("INVALID_CURSOR"));
    }
    let parse =
        |a, b| u64::from_str_radix(&s[a..b], 16).map_err(|_| Failure::invalid("INVALID_CURSOR"));
    let old = parse(0, 16)?;
    let offset = usize::try_from(parse(16, 32)?).map_err(|_| Failure::invalid("INVALID_CURSOR"))?;
    if parse(32, 48)? != state.secret.hash_one((binding, old, offset)) {
        return Err(Failure::invalid("INVALID_CURSOR"));
    }
    if old != revision {
        return Err(Failure::new(
            StatusCode::CONFLICT,
            "CURSOR_STALE",
            "Restart pagination",
        ));
    }
    Ok(offset)
}
fn inspection(
    state: &AppState,
    guard: Arc<Guard>,
    pieces: &[&str],
    p: Params,
    _raw: &str,
) -> Result<Response, Failure> {
    if p.columns.is_some() {
        return Err(Failure::invalid("INVALID_REQUEST"));
    }
    let view = state.engine.inspection_snapshot().map_err(Failure::from)?;
    let limit = p
        .limit
        .unwrap_or(state.config.server.max_inspection_items as usize);
    if limit == 0 || limit > state.config.server.max_inspection_items as usize {
        return Err(Failure::invalid("INVALID_LIMIT"));
    }
    let from = p
        .from
        .as_deref()
        .map(integer)
        .transpose()?
        .unwrap_or(i64::MIN);
    let to =
        p.to.as_deref()
            .map(integer)
            .transpose()?
            .unwrap_or(i64::MAX);
    if from >= to {
        return Err(Failure::invalid("INVALID_TIME_RANGE"));
    }
    let revision = fingerprint(state, &view);
    // Bind normalized filters and path, never a caller-controlled filesystem path.
    let binding = format!(
        "{:?}|{}|{}|{}|{:?}|{:?}|{:?}|{:?}",
        pieces, limit, from, to, p.partition, p.state, p.compression_state, p.compressed
    );
    let offset = offset_cursor(state, &binding, revision, p.cursor.as_deref())?;
    let response_page = |items: Vec<Value>| -> Result<Response, Failure> {
        if offset > items.len() {
            return Err(Failure::invalid("INVALID_CURSOR"));
        }
        let count = items.len();
        let selected = items
            .into_iter()
            .skip(offset)
            .take(limit)
            .collect::<Vec<_>>();
        let end = offset
            .checked_add(selected.len())
            .ok_or_else(Failure::limit)?;
        let next = if end < count {
            Some(page_cursor(state, &binding, revision, end))
        } else {
            None
        };
        encoded(
            state,
            Arc::clone(&guard),
            StatusCode::OK,
            &Page {
                items: selected,
                next_cursor: next,
            },
        )
    };
    if pieces == ["instruments"] {
        if p.from.is_some()
            || p.to.is_some()
            || p.partition.is_some()
            || p.state.is_some()
            || p.compression_state.is_some()
            || p.compressed.is_some()
        {
            return Err(Failure::invalid("INVALID_REQUEST"));
        }
        let items = view
            .instruments
            .iter()
            .map(|(m, _)| {
                serde_json::to_value(RegisterInstrument::from(*m))
                    .map_err(|_| Failure::unavailable())
            })
            .collect::<Result<Vec<_>, _>>()?;
        return response_page(items);
    }
    if pieces == ["storage", "stats"] {
        let mut v = inspect::stats(
            &view,
            None,
            state.started.elapsed().as_secs(),
            state.config.storage.memory_budget_mb * 1_048_576,
        )?;
        let mut windows = 0usize;
        for (m, _) in &view.instruments {
            windows += state.engine.candle_stats(m.uuid, None, None)?.windows;
        }
        v["candle_windows"] = json!(windows.to_string());
        return encoded(state, guard, StatusCode::OK, &v);
    }
    let uuid = match pieces {
        ["storage", "trades", uuid, ..] => id(uuid)?,
        _ => {
            return Err(Failure::new(
                StatusCode::NOT_FOUND,
                "NOT_FOUND",
                "Endpoint not found",
            ));
        }
    };
    if !view.instruments.iter().any(|(m, _)| m.uuid == uuid) {
        return Err(Failure::new(
            StatusCode::NOT_FOUND,
            "INSTRUMENT_NOT_FOUND",
            "Instrument not found",
        ));
    }
    if pieces.len() == 4 && pieces[3] == "stats" {
        let mut v = inspect::stats(
            &view,
            Some(uuid),
            state.started.elapsed().as_secs(),
            state.config.storage.memory_budget_mb * 1_048_576,
        )?;
        let c = state.engine.candle_stats(uuid, None, None)?;
        v["input_revision"] = json!(c.input_revision);
        v["retention_blocked"] = json!(c.retention_blocked);
        return encoded(state, guard, StatusCode::OK, &v);
    }
    let scoped_partition =
        if pieces.len() >= 6 && pieces[3] == "partitions" && pieces[5] == "segments" {
            Some(pieces[4])
        } else {
            None
        };
    if let Some(partition) = p.partition.as_deref().or(scoped_partition) {
        market_storage::partition::PartitionResolver::new(
            state.config.datasets.trades.partitioning.interval.get() as i64,
        )
        .and_then(|r| r.parse(partition))
        .map_err(|_| Failure::invalid("INVALID_PARTITION"))?;
    }
    if p.partition
        .as_deref()
        .zip(scoped_partition)
        .is_some_and(|(a, b)| a != b)
    {
        return Err(Failure::invalid("INVALID_PARTITION"));
    }
    if p.state.as_deref().is_some_and(|s| {
        !matches!(
            s,
            "active" | "sealing" | "sealed" | "deleting" | "corrupted"
        )
    }) || p.compression_state.as_deref().is_some_and(|s| {
        !matches!(
            s,
            "uncompressed" | "queued" | "compressing" | "compressed" | "failed"
        )
    }) {
        return Err(Failure::invalid("INVALID_FILTER"));
    }
    let candidates = view
        .segments
        .iter()
        .filter(|s| {
            s.instrument == uuid
                && s.partition.start().0 < to
                && s.partition.end().0 > from
                && s.max.is_none_or(|max| max >= from)
                && s.min.is_none_or(|min| min < to)
                && p.partition
                    .as_deref()
                    .or(scoped_partition)
                    .is_none_or(|p| s.partition.name() == p)
                && p.state.as_deref().is_none_or(|v| {
                    (if s.corrupted {
                        "corrupted"
                    } else {
                        &s.metadata.state
                    }) == v
                })
                && p.compression_state
                    .as_deref()
                    .is_none_or(|v| s.compression_state == v)
                && p.compressed
                    .is_none_or(|v| (s.metadata.codec == "zstd") == v)
        })
        .collect::<Vec<_>>();
    if pieces.len() == 4 && pieces[3] == "partitions" {
        return response_page(inspect::partitions(&candidates).map_err(Failure::from)?);
    }
    if pieces.len() == 7 && scoped_partition.is_some() {
        let number = pieces[6]
            .parse::<u64>()
            .ok()
            .filter(|n| *n > 0 && format!("{n:06}") == pieces[6])
            .ok_or_else(|| Failure::invalid("INVALID_SEGMENT"))?;
        let s = candidates
            .iter()
            .find(|s| s.sequence == number)
            .ok_or_else(|| {
                Failure::new(
                    StatusCode::NOT_FOUND,
                    "SEGMENT_NOT_FOUND",
                    "Segment not found",
                )
            })?;
        return encoded(
            state,
            guard,
            StatusCode::OK,
            &inspect::segment(s).map_err(Failure::from)?,
        );
    }
    if pieces.len() == 4 && pieces[3] == "segments"
        || pieces.len() == 6 && scoped_partition.is_some()
    {
        if offset > candidates.len() {
            return Err(Failure::invalid("INVALID_CURSOR"));
        }
        let selected = candidates
            .iter()
            .skip(offset)
            .take(limit)
            .map(|s| inspect::segment(s).map_err(Failure::from))
            .collect::<Result<Vec<_>, _>>()?;
        let end = offset
            .checked_add(selected.len())
            .ok_or_else(Failure::limit)?;
        let next = if end < candidates.len() {
            Some(page_cursor(state, &binding, revision, end))
        } else {
            None
        };
        return encoded(
            state,
            guard,
            StatusCode::OK,
            &Page {
                items: selected,
                next_cursor: next,
            },
        );
    }
    Err(Failure::new(
        StatusCode::NOT_FOUND,
        "NOT_FOUND",
        "Endpoint not found",
    ))
}
fn metrics(state: &AppState, guard: Arc<Guard>) -> Result<Response, Failure> {
    let stats = state.engine.stats().map_err(Failure::from)?;
    let m = &state.metrics;
    let count = m.requests.load(Ordering::Relaxed);
    let completed = m.buckets[4].load(Ordering::Relaxed);
    let mut text = format!(
        "# TYPE mdse_requests_total counter\nmdse_requests_total {count}\nmdse_errors_total {}\nmdse_accepted_trades_total {}\nmdse_rejected_trades_total {}\nmdse_query_rows_total {}\nmdse_managed_memory_bytes {}\nmdse_buffered_rows {}\nmdse_active_buffers {}\nmdse_compression_pending {}\nmdse_retired_generations {}\n# TYPE mdse_request_duration_seconds histogram\n",
        m.errors.load(Ordering::Relaxed),
        m.accepted.load(Ordering::Relaxed),
        m.rejected.load(Ordering::Relaxed),
        m.rows.load(Ordering::Relaxed),
        stats.managed_memory_bytes,
        stats.buffered_rows,
        stats.active_buffers,
        stats.compression_pending,
        stats.retired_generations
    );
    text.push_str(&state.events.render());
    if let Some(ctrl) = &state.metadata {
        text.push_str(&ctrl.metrics());
    }
    for (bucket, bound) in m.buckets.iter().zip(["0.001", "0.01", "0.1", "1", "+Inf"]) {
        text.push_str(&format!(
            "mdse_request_duration_seconds_bucket{{le=\"{bound}\"}} {}\n",
            bucket.load(Ordering::Relaxed)
        ));
    }
    text.push_str(&format!(
        "mdse_request_duration_seconds_sum {}\nmdse_request_duration_seconds_count {completed}\n",
        m.micros.load(Ordering::Relaxed) as f64 / 1e6
    ));
    if text.len() > state.config.server.max_response_bytes as usize {
        return Err(Failure::limit());
    }
    Response::builder()
        .header(header::CONTENT_TYPE, "text/plain; version=0.0.4")
        .body(Body::from(bytes::Bytes::from_owner(LeasedBytes {
            bytes: text.into_bytes(),
            _guard: guard,
        })))
        .map_err(|_| Failure::unavailable())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn storage_errors_are_sanitized_and_mapped() {
        for (error, status) in [
            (StorageError::OutsideRetention, 422),
            (StorageError::CursorStale, 409),
            (StorageError::Corrupt("private/path"), 500),
            (StorageError::Limit("secret"), 429),
            (
                StorageError::Io(std::io::Error::from(std::io::ErrorKind::StorageFull)),
                507,
            ),
        ] {
            let e = Failure::from(error);
            assert_eq!(e.status.as_u16(), status);
            let s = serde_json::to_string(&e.body).unwrap();
            assert!(!s.contains("private/path"));
            assert!(!s.contains("secret"));
        }
    }
    #[test]
    fn query_parser_rejects_unknown_duplicate_and_out_of_range_fields() {
        for q in [
            "unknown=x",
            "limit=1&limit=2",
            "limit=-1",
            "limit=18446744073709551616",
            "compressed=no",
        ] {
            assert!(params(Some(q)).is_err(), "{q}");
        }
        assert!(integer("9223372036854775808").is_err());
        assert!(id("../x").is_err());
    }
    fn fixture() -> (tempfile::TempDir, Application) {
        let root = tempfile::tempdir().unwrap();
        let mut config = Config::from_toml(
            r#"
[server]
max_batch_rows=100
max_query_rows=100
default_query_rows=10
max_concurrent_queries=2
max_concurrent_requests=8
max_request_bytes=65536
max_response_bytes=65536
max_inspection_items=2
[storage]
memory_budget_mb=48
maintenance_memory_reserve_mb=12
max_active_buffers=2
[datasets.trades.buffer]
max_size_mb=1
max_rows=10
[datasets.trades.segment]
block_rows=2
[datasets.trades.compression]
enabled=false
[datasets.trades.retention]
enabled=false
"#,
            [],
        )
        .unwrap();
        config.storage.data_dir = root.path().to_str().unwrap().into();
        let app = Application::open(config, None).unwrap();
        (root, app)
    }
    async fn call(
        router: &Router,
        method: &str,
        path: &str,
        body: Value,
        _auth: bool,
    ) -> (u16, Value) {
        use tower::ServiceExt;
        let mut request = axum::http::Request::builder()
            .method(method)
            .uri(path)
            .header(header::CONTENT_TYPE, "application/json");

        let bytes = if method == "POST" {
            serde_json::to_vec(&body).unwrap()
        } else {
            Vec::new()
        };
        request = request.header(header::CONTENT_LENGTH, bytes.len());
        let response = router
            .clone()
            .oneshot(request.body(Body::from(bytes)).unwrap())
            .await
            .unwrap();
        let status = response.status().as_u16();
        let bytes = to_bytes(response.into_body(), 65536).await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }
    fn registration() -> Value {
        json!({"uuid":"019b2a1c-7f10-7000-8000-123456789abc","price_scale":8,"quantity_scale":6})
    }
    fn trade(ts: i64) -> Value {
        json!({"exchange_ts":ts.to_string(),"receive_ts":i64::MAX.to_string(),"price":i64::MIN.to_string(),"quantity":"1","side":"unknown","trade_id":format!("ą-{ts}")})
    }
    #[tokio::test]
    async fn registration_write_projection_inspection_flush_and_health_follow_contracts() {
        let (_root, app) = fixture();
        let router = app.router();
        let uuid = registration()["uuid"].as_str().unwrap().to_owned();
        assert_eq!(
            call(&router, "GET", "/health/live", Value::Null, false)
                .await
                .0,
            200
        );
        assert_eq!(
            call(&router, "GET", "/api/v1/storage/stats", Value::Null, false)
                .await
                .0,
            200
        );
        assert_eq!(
            call(&router, "POST", "/api/v1/instruments", registration(), true)
                .await
                .0,
            201
        );
        assert_eq!(
            call(&router, "POST", "/api/v1/instruments", registration(), true)
                .await
                .0,
            200
        );
        let mut conflict = registration();
        conflict["price_scale"] = json!(7);
        assert_eq!(
            call(&router, "POST", "/api/v1/instruments", conflict, true)
                .await
                .0,
            409
        );
        let batch = json!({"instrument_id":uuid,"trades":[trade(2),trade(1)]});
        let (status, result) = call(&router, "POST", "/api/v1/trades", batch, true).await;
        assert_eq!(status, 200);
        assert_eq!(result["accepted"], 2);
        assert_eq!(result["durability"], "buffered");
        let (status, page) = call(
            &router,
            "GET",
            &format!("/api/v1/trades/{uuid}?from=0&to=3&columns=exchange_ts,price&limit=1"),
            Value::Null,
            true,
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(page["trades"][0]["exchange_ts"], "1");
        assert_eq!(page["trades"][0]["price"], i64::MIN.to_string());
        assert!(page["trades"][0].get("receive_ts").is_none());
        let cursor = page["next_cursor"].as_str().unwrap();
        let (_,next)=call(&router,"GET",&format!("/api/v1/trades/{uuid}?from=0&to=3&columns=exchange_ts,price&limit=1&cursor={cursor}"),Value::Null,true).await;
        assert_eq!(next["trades"][0]["exchange_ts"], "2");
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/v1/storage/flush",
                json!({"instrument_id":uuid}),
                true
            )
            .await
            .0,
            200
        );
        assert_eq!(call(&router,"GET",&format!("/api/v1/trades/{uuid}?from=0&to=3&columns=exchange_ts,price&limit=1&cursor={cursor}"),Value::Null,true).await.0,409);
        for path in [
            "/api/v1/instruments".to_owned(),
            format!("/api/v1/instruments/{uuid}"),
            "/api/v1/storage/datasets".into(),
            "/api/v1/storage/stats".into(),
            format!("/api/v1/storage/trades/{uuid}/stats"),
            format!("/api/v1/storage/trades/{uuid}/partitions"),
            format!("/api/v1/storage/trades/{uuid}/segments"),
            format!("/api/v1/storage/trades/{uuid}/partitions/1970-01-01T00-00-00Z/segments"),
            format!(
                "/api/v1/storage/trades/{uuid}/partitions/1970-01-01T00-00-00Z/segments/000001"
            ),
            "/health/ready".into(),
        ] {
            let (status, value) = call(&router, "GET", &path, Value::Null, true).await;
            assert_eq!(status, 200, "{path}: {value}");
            assert!(!value.to_string().contains("/Users/"));
        }
        let (_, details) = call(
            &router,
            "GET",
            &format!(
                "/api/v1/storage/trades/{uuid}/partitions/1970-01-01T00-00-00Z/segments/000001"
            ),
            Value::Null,
            true,
        )
        .await;
        assert_eq!(details["committed_rows"], "2");
        assert_eq!(details["columns"].as_array().unwrap().len(), 12);
        drop(router);
        app.shutdown().await.unwrap();
    }
    #[tokio::test]
    async fn invalid_requests_are_structured_and_never_partially_validate_a_batch() {
        let (_root, app) = fixture();
        let router = app.router();
        let uuid = registration()["uuid"].as_str().unwrap().to_owned();
        call(&router, "POST", "/api/v1/instruments", registration(), true).await;
        let mut bad = trade(1);
        bad["quantity"] = json!("0");
        let (status, result) = call(
            &router,
            "POST",
            "/api/v1/trades",
            json!({"instrument_id":uuid,"trades":[trade(0),bad]}),
            true,
        )
        .await;
        assert_eq!(status, 422);
        assert_eq!(result["error"]["code"], "INVALID_TRADE");
        assert_eq!(app.state.engine.stats().unwrap().buffered_rows, 0);
        for (path, expected) in [
            (format!("/api/v1/trades/{uuid}?from=3&to=0"), 400),
            (
                format!("/api/v1/trades/{uuid}?from=0&to=3&columns=price,price"),
                400,
            ),
            (format!("/api/v1/trades/{uuid}?from=0&to=3&limit=101"), 400),
            (
                format!("/api/v1/trades/{uuid}?from=0&to=3&state=active"),
                400,
            ),
            ("/api/v1/instruments/bad".into(), 400),
            (
                format!("/api/v1/storage/trades/{uuid}/partitions/../../segments"),
                404,
            ),
            (
                format!("/api/v1/storage/trades/{uuid}/segments?state=bad"),
                400,
            ),
            (
                format!(
                    "/api/v1/storage/trades/{uuid}/partitions/1970-01-01T00-00-00Z/segments/000099"
                ),
                404,
            ),
        ] {
            let (status, value) = call(&router, "GET", &path, Value::Null, true).await;
            assert_eq!(status, expected, "{path}: {value}");
            assert!(value.get("error").is_some());
        }
        use tower::ServiceExt;
        let response = router
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/v1/trades")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::CONTENT_LENGTH, 65537)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        drop(response);
        drop(router);
        app.shutdown().await.unwrap();
    }
    #[tokio::test]
    async fn inspection_cursors_bind_filters_revisions_and_limits() {
        let (_root, app) = fixture();
        let router = app.router();
        let mut first = registration();
        let second = "019b2a1c-7f10-7000-8000-123456789abd";
        call(&router, "POST", "/api/v1/instruments", first.clone(), true).await;
        first["uuid"] = json!(second);
        call(&router, "POST", "/api/v1/instruments", first.clone(), true).await;
        let (_, page) = call(
            &router,
            "GET",
            "/api/v1/instruments?limit=1",
            Value::Null,
            true,
        )
        .await;
        let cursor = page["next_cursor"].as_str().unwrap();
        assert_eq!(
            call(
                &router,
                "GET",
                &format!("/api/v1/instruments?limit=2&cursor={cursor}"),
                Value::Null,
                true
            )
            .await
            .0,
            400
        );
        assert_eq!(
            call(
                &router,
                "GET",
                &format!("/api/v1/instruments?limit=1&cursor={cursor}"),
                Value::Null,
                true
            )
            .await
            .0,
            200
        );
        first["uuid"] = json!("019b2a1c-7f10-7000-8000-123456789abe");
        call(&router, "POST", "/api/v1/instruments", first, true).await;
        assert_eq!(
            call(
                &router,
                "GET",
                &format!("/api/v1/instruments?limit=1&cursor={cursor}"),
                Value::Null,
                true
            )
            .await
            .0,
            409
        );
        drop(router);
        app.shutdown().await.unwrap();
    }
    #[tokio::test]
    async fn query_request_and_flush_admission_are_bounded_and_metrics_have_no_uuid_labels() {
        let (_root, app) = fixture();
        let router = app.router();
        let all = Arc::clone(&app.state.requests)
            .acquire_many_owned(8)
            .await
            .unwrap();
        assert_eq!(
            call(&router, "GET", "/health/live", Value::Null, false)
                .await
                .0,
            429
        );
        drop(all);
        let queries = Arc::clone(&app.state.queries)
            .acquire_many_owned(2)
            .await
            .unwrap();
        assert_eq!(
            call(
                &router,
                "GET",
                "/api/v1/trades/019b2a1c-7f10-7000-8000-123456789abc?from=0&to=1",
                Value::Null,
                true
            )
            .await
            .0,
            429
        );
        drop(queries);
        let flush = Arc::clone(&app.state.flush).acquire_owned().await.unwrap();
        assert_eq!(
            call(&router, "POST", "/api/v1/storage/flush", json!({}), true)
                .await
                .0,
            429
        );
        drop(flush);
        use tower::ServiceExt;
        let response = router
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let text = String::from_utf8(
            to_bytes(response.into_body(), 65536)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert!(text.contains("mdse_requests_total"));
        assert!(!text.contains("019b"));
        app.state.degraded.store(true, Ordering::Release);
        assert_eq!(
            call(&router, "GET", "/health/ready", Value::Null, false)
                .await
                .0,
            503
        );
        drop(router);
        app.shutdown().await.unwrap();
    }
    #[test]
    fn partial_write_maps_exact_input_positions_and_sanitizes_operating_failure() {
        let error = partial_failure(
            2,
            3,
            StorageError::Io(std::io::Error::from(std::io::ErrorKind::StorageFull)),
        );
        assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(error.body.error.code, "PARTIAL_WRITE");
        assert_eq!(error.body.accepted, Some(2));
        assert_eq!(error.body.rejected, Some(1));
        assert_eq!(error.body.accepted_ranges.unwrap()[0].end, 2);
        assert!(
            partial_failure(4, 3, StorageError::Unavailable)
                .body
                .accepted
                .is_none()
        );
    }
    #[tokio::test]
    async fn observed_corruption_degrades_readiness_and_catalog_state_without_leaking_paths() {
        let (root, app) = fixture();
        let router = app.router();
        let uuid = registration()["uuid"].as_str().unwrap().to_owned();
        call(&router, "POST", "/api/v1/instruments", registration(), true).await;
        call(
            &router,
            "POST",
            "/api/v1/trades",
            json!({"instrument_id":uuid,"trades":[trade(1)]}),
            true,
        )
        .await;
        call(&router, "POST", "/api/v1/storage/flush", json!({}), true).await;
        let column = root.path().join(format!(
            "datasets/trades/layout_v1/{uuid}/1970-01-01T00-00-00Z/000001/gen_000001/price.col"
        ));
        std::fs::write(&column, [0; 8]).unwrap();
        let (status, error) = call(
            &router,
            "GET",
            &format!("/api/v1/trades/{uuid}?from=0&to=2&columns=price"),
            Value::Null,
            true,
        )
        .await;
        assert_eq!(status, 500);
        assert_eq!(error["error"]["code"], "CORRUPTED_SEGMENT");
        assert!(!error.to_string().contains(root.path().to_str().unwrap()));
        assert_eq!(
            call(&router, "GET", "/health/ready", Value::Null, false)
                .await
                .0,
            503
        );
        let (_, stats) = call(&router, "GET", "/api/v1/storage/stats", Value::Null, true).await;
        assert_eq!(stats["segment_counts"]["corrupted"], "1");
        drop(router);
        assert!(app.shutdown().await.is_err());
        assert!(column.exists());
    }
    #[tokio::test]
    async fn blocking_work_keeps_its_admission_and_memory_after_http_timeout() {
        let (_root, app) = fixture();
        let before = app.state.engine.stats().unwrap().managed_memory_bytes;
        let guard = Arc::new(Guard {
            _permit: Arc::clone(&app.state.requests).try_acquire_owned().unwrap(),
            _memory: app.state.engine.reserve_memory(65536).unwrap(),
        });
        let (started, waiting) = tokio::sync::oneshot::channel();
        let (release, done) = std::sync::mpsc::sync_channel::<()>(1);
        let job = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let _ = started.send(());
            done.recv().unwrap();
        });
        waiting.await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(1), job)
                .await
                .is_err()
        );
        assert_eq!(app.state.requests.available_permits(), 7);
        assert!(app.state.engine.stats().unwrap().managed_memory_bytes >= before + 65536);
        release.send(()).unwrap();
        for _ in 0..100 {
            if app.state.requests.available_permits() == 8 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(app.state.requests.available_permits(), 8);
        app.shutdown().await.unwrap();
    }
    #[test]
    fn openapi_covers_every_required_operation_and_references_resolve() {
        let document: Value =
            serde_json::from_str(include_str!("../../../docs/openapi.json")).unwrap();
        assert_eq!(document["openapi"], "3.1.0");
        fn walk(v: &Value, root: &Value) {
            match v {
                Value::Object(map) => {
                    if let Some(reference) = map.get("$ref") {
                        let path = reference.as_str().unwrap().strip_prefix('#').unwrap();
                        assert!(root.pointer(path).is_some(), "{path}");
                    }
                    for v in map.values() {
                        walk(v, root);
                    }
                }
                Value::Array(items) => {
                    for v in items {
                        walk(v, root);
                    }
                }
                _ => {}
            }
        }
        walk(&document, &document);
        assert_eq!(document["paths"].as_object().unwrap().len(), 70);
        assert!(document.get("security").is_none());
        assert!(document["components"].get("securitySchemes").is_none());
        for (resource, method) in [
            ("catalog/search", "get"),
            ("instruments/{uuid}/settings", "put"),
            ("sync/jobs", "post"),
            ("collection/selections/apply", "post"),
        ] {
            assert!(document["paths"][format!("/api/v1/{resource}")][method].is_object());
        }
        assert!(document["paths"]["/api/v1/ingest/trades"]["post"].is_object());
        assert!(document["paths"]["/api/v1/storage/ingest/stats"]["get"].is_object());
        assert!(document["paths"]["/api/v1/instruments"]["post"].is_object());
        assert!(document["paths"]["/api/v1/instruments"]["get"].is_object());
    }
    #[tokio::test]
    async fn a_stalled_request_body_times_out_without_acceptance_or_leaked_admission() {
        struct Pending;
        impl http_body::Body for Pending {
            type Data = bytes::Bytes;
            type Error = std::io::Error;
            fn poll_frame(
                self: std::pin::Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>>
            {
                std::task::Poll::Pending
            }
        }
        let (_root, mut app) = fixture();
        Arc::get_mut(&mut app.state)
            .unwrap()
            .config
            .server
            .request_timeout = "1ms".to_owned().try_into().unwrap();
        let router = app.router();
        use tower::ServiceExt;
        let response = router
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/v1/trades")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::CONTENT_LENGTH, 16)
                    .body(Body::new(Pending))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        drop(response);
        assert_eq!(app.state.requests.available_permits(), 8);
        assert_eq!(app.state.engine.stats().unwrap().buffered_rows, 0);
        drop(router);
        app.shutdown().await.unwrap();
    }
}
