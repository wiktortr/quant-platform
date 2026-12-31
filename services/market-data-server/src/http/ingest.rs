use super::*;
use market_types::{InstrumentMetadata, Scale};
use serde::Deserialize;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct IngestConfig {
    pub enabled: bool,
    pub bind: String,
    pub trusted_network: bool,
    pub max_batch_rows: usize,
    pub max_frame_bytes: usize,
    pub receive_hwm: i32,
    pub send_hwm: i32,
    pub max_queue_bytes: usize,
    pub max_queue_batches: usize,
}
impl IngestConfig {
    pub fn valid(&self) -> bool {
        let local = self
            .bind
            .strip_prefix("tcp://")
            .and_then(|v| v.parse::<std::net::SocketAddr>().ok())
            .is_some_and(|a| a.ip().is_loopback());
        (local || (self.trusted_network && self.bind.starts_with("tcp://")))
            && (1..=100000).contains(&self.max_batch_rows)
            && (1024..=16777216).contains(&self.max_frame_bytes)
            && self.send_hwm > 0
            && self.receive_hwm > 0
            && self.max_queue_batches > 0
            && self.max_queue_bytes >= self.max_frame_bytes
    }
}
#[derive(Default)]
pub(super) struct Counters {
    inserted: AtomicU64,
    duplicates: AtomicU64,
    rejected: AtomicU64,
    partial: AtomicU64,
    conflicts: AtomicU64,
    micros: AtomicU64,
}
impl Counters {
    pub fn stats(&self, state: &AppState) -> Value {
        let mut v = json!({"limits":state.config.ingest,"retention_enabled":state.config.datasets.trades.retention.enabled,"retention_ns":state.config.datasets.trades.retention.duration.get().to_string()});
        for (k, c) in [
            ("accepted", &self.inserted),
            ("duplicates", &self.duplicates),
            ("partial", &self.partial),
            ("rejected", &self.rejected),
            ("conflicts", &self.conflicts),
            ("processing_us", &self.micros),
        ] {
            v[k] = json!(c.load(Ordering::Relaxed).to_string());
        }
        v
    }
}
fn apply(state: &AppState, body: &[u8], ack: &mut IngestAck) -> Result<(), Failure> {
    let cfg = &state.config.ingest;
    if body.len() > cfg.max_frame_bytes {
        return Err(Failure::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "BATCH_TOO_LARGE",
            "frame limit",
        ));
    }
    let b: IngestBatch = json_body(body)?;
    if b.batch_id.is_empty() || b.batch_id.len() > 128 {
        return Err(Failure::invalid("INVALID_BATCH_ID"));
    }
    ack.batch_id = Some(b.batch_id);
    if b.schema_version != 1 || b.operation != "ingest.trades" || b.trades.is_empty() {
        return Err(Failure::invalid("INVALID_REQUEST"));
    }
    if b.trades.len()
        > cfg
            .max_batch_rows
            .min(state.config.server.max_batch_rows as usize)
    {
        return Err(Failure::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "BATCH_TOO_LARGE",
            "batch limit",
        ));
    }
    let scale = |v| Scale::new(v).map_err(|_| Failure::invalid("INVALID_SCALE"));
    let meta = InstrumentMetadata {
        uuid: id(&b.instrument_id)?,
        price_scale: scale(b.price_scale)?,
        quantity_scale: scale(b.quantity_scale)?,
    };
    let mut rows = Vec::with_capacity(b.trades.len());
    for (i, t) in b.trades.into_iter().enumerate() {
        rows.push(
            t.into_trade(state.config.datasets.trades.max_trade_id_bytes as usize)
                .map_err(|_| {
                    ack.error_index = Some(i);
                    Failure::new(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "INVALID_TRADE",
                        "invalid execution",
                    )
                })?,
        );
    }
    let _access = super::metadata::access(state, meta.uuid, true)?;
    let r = state
        .engine
        .ingest_trades(meta, b.settings_revision, &rows)?;
    ack.processed = r.processed;
    ack.inserted = r.inserted;
    ack.duplicates = r.processed - r.inserted;
    if let Some(e) = r.error {
        ack.error_index = Some(r.processed);
        return Err(e.into());
    }
    Ok(())
}
pub(super) fn receive(state: &AppState, body: &[u8]) -> (StatusCode, IngestAck) {
    let start = Instant::now();
    let mut ack = IngestAck {
        schema_version: 1,
        batch_id: None,
        status: "ok".into(),
        processed: 0,
        inserted: 0,
        duplicates: 0,
        retryable: false,
        error: None,
        error_index: None,
    };
    let m = &state.ingest;
    let mut code = StatusCode::OK;
    if let Err(f) = apply(state, body, &mut ack) {
        if f.status == StatusCode::CONFLICT {
            m.conflicts.fetch_add(1, Ordering::Relaxed);
        }
        if ack.processed == 0 {
            code = f.status;
            ack.status = "rejected".into();
            m.rejected.fetch_add(1, Ordering::Relaxed);
        } else {
            ack.status = "partial".into();
            m.partial.fetch_add(1, Ordering::Relaxed);
        }
        ack.retryable = f.body.error.retryable;
        ack.error = Some(f.body.error);
    }
    m.inserted.fetch_add(ack.inserted as u64, Ordering::Relaxed);
    m.duplicates
        .fetch_add(ack.duplicates as u64, Ordering::Relaxed);
    m.micros
        .fetch_add(start.elapsed().as_micros() as u64, Ordering::Relaxed);
    (code, ack)
}
pub(crate) struct Listener(Arc<AtomicBool>, Option<std::thread::JoinHandle<()>>);
impl Drop for Listener {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
        if let Some(h) = self.1.take() {
            let _ = h.join();
        }
    }
}
pub(crate) fn start(
    state: &Arc<AppState>,
) -> Result<Option<Listener>, Box<dyn std::error::Error + Send + Sync>> {
    let cfg = &state.config.ingest;
    if !cfg.enabled {
        return Ok(None);
    }
    let s = zmq::Context::new().socket(zmq::ROUTER)?;
    let cap = cfg
        .max_queue_batches
        .min(cfg.max_queue_bytes / cfg.max_frame_bytes)
        .min(i32::MAX as usize) as i32;
    s.set_rcvhwm(cfg.receive_hwm.min(cap))?;
    s.set_sndhwm(cfg.send_hwm.min(cap))?;
    s.set_linger(0)?;
    s.set_rcvtimeo(100)?;
    s.set_sndtimeo(100)?;
    s.set_maxmsgsize((cfg.max_frame_bytes + 1) as i64)?;
    s.bind(&cfg.bind)?;
    let stop = Arc::new(AtomicBool::new(false));
    let stopping = stop.clone();
    let app = Arc::downgrade(state);
    let worker = std::thread::Builder::new()
        .name("mdse-ingest".into())
        .spawn(move || {
            while !stopping.load(Ordering::Acquire) {
                let route = match s.recv_bytes(0) {
                    Ok(v) => v,
                    Err(zmq::Error::EAGAIN) => continue,
                    Err(e) => {
                        tracing::error!(error=%e,"ingest socket failed");
                        break;
                    }
                };
                let Some(state) = app.upgrade() else { break };
                if !state.ready.load(Ordering::Acquire) {
                    break;
                }
                let Ok(mut frame) = s.recv_bytes(0) else {
                    continue;
                };
                while s.get_rcvmore().unwrap_or(false) {
                    frame.clear();
                    if s.recv_msg(0).is_err() {
                        break;
                    }
                }
                let (_, ack) = receive(&state, &frame);
                if let Ok(bytes) = serde_json::to_vec(&ack)
                    && s.send_multipart([route, bytes], 0).is_err()
                {
                    tracing::warn!("ingest ACK unavailable")
                }
            }
        })?;
    Ok(Some(Listener(stop, Some(worker))))
}
