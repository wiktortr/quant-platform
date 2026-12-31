//! Bounded async REST client. Requests are never automatically retried.
use market_protocol::{wire::ProjectedTrade, *};
use serde::{Serialize, de::DeserializeOwned};
use std::{sync::Arc, time::Duration};
use tokio::sync::Semaphore;
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("invalid client configuration or request")]
    Invalid,
    #[error("client resource limit exceeded")]
    Limit,
    #[error("HTTP transport failed; write acceptance may be uncertain")]
    Transport,
    #[error("invalid response from server")]
    Protocol,
    #[error("server returned HTTP {status}: {error:?}")]
    Api {
        status: u16,
        error: Box<ErrorResponse>,
    },
}
#[derive(Clone)]
pub struct Client {
    http: reqwest::Client,
    base: reqwest::Url,

    max_request: usize,
    max_response: usize,
    slots: Arc<Semaphore>,
}
#[derive(Clone)]
pub struct ClientConfig {
    pub base_url: String,

    pub timeout: Duration,
    pub max_request_bytes: usize,
    pub max_response_bytes: usize,
    pub max_concurrent_requests: usize,
}
impl std::fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ClientConfig([REDACTED])")
    }
}
#[derive(Debug, Clone)]
pub struct TradeQuery {
    pub from: i64,
    pub to: i64,
    pub columns: Option<Vec<String>>,
    pub limit: usize,
    pub cursor: Option<String>,
}
impl Client {
    pub fn new(config: ClientConfig) -> Result<Self, ClientError> {
        if config.base_url.len() > 8192 {
            return Err(ClientError::Invalid);
        }
        let base = reqwest::Url::parse(&config.base_url).map_err(|_| ClientError::Invalid)?;
        if !matches!(base.scheme(), "http" | "https")
            || base.host_str().is_none()
            || base.path() != "/"
            || base.query().is_some()
            || base.fragment().is_some()
            || !base.username().is_empty()
            || base.password().is_some()
            || config.timeout.is_zero()
            || config.max_request_bytes == 0
            || config.max_response_bytes == 0
            || config.max_concurrent_requests == 0
            || config.max_concurrent_requests > Semaphore::MAX_PERMITS
        {
            return Err(ClientError::Invalid);
        }
        let http = reqwest::Client::builder()
            .timeout(config.timeout)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .pool_max_idle_per_host(config.max_concurrent_requests)
            .build()
            .map_err(|_| ClientError::Invalid)?;
        Ok(Self {
            http,
            base,

            max_request: config.max_request_bytes,
            max_response: config.max_response_bytes,
            slots: Arc::new(Semaphore::new(config.max_concurrent_requests)),
        })
    }
    async fn execute<T: DeserializeOwned>(
        &self,
        method: reqwest::Method,
        path: &[&str],
        query: &[(String, String)],
        body: Option<Vec<u8>>,
    ) -> Result<T, ClientError> {
        let bytes = self.raw(method, path, query, body).await?;
        serde_json::from_slice(&bytes).map_err(|_| ClientError::Protocol)
    }
    async fn raw(
        &self,
        method: reqwest::Method,
        path: &[&str],
        query: &[(String, String)],
        body: Option<Vec<u8>>,
    ) -> Result<Vec<u8>, ClientError> {
        self.raw_if(method, path, query, body, None, None).await
    }
    async fn raw_if(
        &self,
        method: reqwest::Method,
        path: &[&str],
        query: &[(String, String)],
        body: Option<Vec<u8>>,
        revision: Option<u64>,
        key: Option<&str>,
    ) -> Result<Vec<u8>, ClientError> {
        let _slot = Arc::clone(&self.slots)
            .try_acquire_owned()
            .map_err(|_| ClientError::Limit)?;
        if body.as_ref().is_some_and(|b| b.len() > self.max_request) {
            return Err(ClientError::Limit);
        }
        let url_bytes = path
            .iter()
            .try_fold(self.base.as_str().len(), |n, p| {
                p.len()
                    .checked_mul(3)
                    .and_then(|b| n.checked_add(b))
                    .and_then(|n| n.checked_add(1))
            })
            .and_then(|n| {
                query.iter().try_fold(n, |n, (k, v)| {
                    k.len()
                        .checked_add(v.len())
                        .and_then(|b| b.checked_mul(3))
                        .and_then(|b| n.checked_add(b))
                        .and_then(|n| n.checked_add(2))
                })
            });
        if url_bytes.is_none_or(|n| n > 8192) || path.iter().any(|p| matches!(*p, "." | "..")) {
            return Err(ClientError::Limit);
        }
        let mut url = self.base.clone();
        {
            let mut segments = url.path_segments_mut().map_err(|_| ClientError::Invalid)?;
            segments.clear();
            for part in path {
                segments.push(part);
            }
        }
        let mut request = self.http.request(method, url).query(query);
        if let Some(key) = key {
            request = request.header("Idempotency-Key", key);
        }
        if let Some(n) = revision {
            request = request.header(reqwest::header::IF_MATCH, format!("\"{n}\""));
        }
        if let Some(body) = body {
            request = request
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body);
        }
        let mut response = request.send().await.map_err(|_| ClientError::Transport)?;
        let status = response.status();
        if response
            .content_length()
            .is_some_and(|n| n > self.max_response as u64)
        {
            return Err(ClientError::Limit);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| ClientError::Transport)? {
            if bytes
                .len()
                .checked_add(chunk.len())
                .is_none_or(|n| n > self.max_response)
            {
                return Err(ClientError::Limit);
            }
            bytes
                .try_reserve(chunk.len())
                .map_err(|_| ClientError::Limit)?;
            bytes.extend_from_slice(&chunk);
        }
        if !status.is_success() {
            return Err(ClientError::Api {
                status: status.as_u16(),
                error: serde_json::from_slice(&bytes).map_err(|_| ClientError::Protocol)?,
            });
        }
        Ok(bytes)
    }
    fn body<T: Serialize>(&self, value: &T) -> Result<Vec<u8>, ClientError> {
        bounded_json(value, self.max_request).map_err(|_| ClientError::Limit)
    }
    /// Search one bounded page. Pass the original filters with each cursor.
    pub async fn search_catalog(
        &self,
        query: &[(String, String)],
    ) -> Result<MetadataPage<CatalogHit>, ClientError> {
        let page = self
            .metadata("GET", "catalog/search", query, None, None, None)
            .await?;
        serde_json::from_value(page).map_err(|_| ClientError::Protocol)
    }

    /// Catalog and control endpoints relative to /api/v1.
    pub async fn metadata(
        &self,
        method: &str,
        resource: &str,
        query: &[(String, String)],
        body: Option<&serde_json::Value>,
        revision: Option<u64>,
        key: Option<&str>,
    ) -> Result<serde_json::Value, ClientError> {
        if !matches!(method, "GET" | "PATCH" | "POST" | "PUT")
            || resource.len() > 8192
            || resource.split('/').any(str::is_empty)
        {
            return Err(ClientError::Invalid);
        }
        let mut path = vec!["api", "v1"];
        path.extend(resource.split('/'));
        let bytes = self
            .raw_if(
                method.parse().map_err(|_| ClientError::Invalid)?,
                &path,
                query,
                body.map(|v| self.body(v)).transpose()?,
                revision,
                key,
            )
            .await?;
        serde_json::from_slice(&bytes).map_err(|_| ClientError::Protocol)
    }
    pub async fn ingest_trades(&self, batch: &IngestBatch) -> Result<IngestAck, ClientError> {
        let ack: IngestAck = self
            .execute(
                reqwest::Method::POST,
                &["api", "v1", "ingest", "trades"],
                &[],
                Some(self.body(batch)?),
            )
            .await?;
        if !ack.matches(&batch.batch_id, batch.trades.len()) {
            return Err(ClientError::Protocol);
        }
        Ok(ack)
    }
    pub async fn register_instrument(
        &self,
        command: &RegisterInstrument,
    ) -> Result<RegisterInstrument, ClientError> {
        if command.uuid.len() != 36 {
            return Err(ClientError::Invalid);
        }
        market_types::InstrumentMetadata::try_from(command.clone())
            .map_err(|_| ClientError::Invalid)?;
        let response: RegisterInstrument = self
            .execute(
                reqwest::Method::POST,
                &["api", "v1", "instruments"],
                &[],
                Some(self.body(command)?),
            )
            .await?;
        if response != *command {
            return Err(ClientError::Protocol);
        }
        Ok(response)
    }
    pub async fn instrument(
        &self,
        id: market_types::InstrumentId,
    ) -> Result<RegisterInstrument, ClientError> {
        let detail = self.instrument_details(id).await?;
        let response = RegisterInstrument {
            uuid: detail.uuid,
            price_scale: detail.price_scale,
            quantity_scale: detail.quantity_scale,
        };
        let metadata = market_types::InstrumentMetadata::try_from(response.clone())
            .map_err(|_| ClientError::Protocol)?;
        if metadata.uuid != id {
            return Err(ClientError::Protocol);
        }
        Ok(response)
    }
    pub async fn instrument_details(
        &self,
        id: market_types::InstrumentId,
    ) -> Result<InstrumentDetails, ClientError> {
        let d: InstrumentDetails = self
            .execute(
                reqwest::Method::GET,
                &["api", "v1", "instruments", &id.to_string()],
                &[],
                None,
            )
            .await?;
        if d.uuid != id.to_string() || d.price_scale > 18 || d.quantity_scale > 18 {
            return Err(ClientError::Protocol);
        }
        Ok(d)
    }
    pub async fn register_with_candles(
        &self,
        m: &RegisterInstrument,
        cfg: &market_types::Settings,
    ) -> Result<RegisterInstrument, ClientError> {
        let mut body = serde_json::json!(m);
        body["candles"] = serde_json::json!(cfg);
        self.execute(
            reqwest::Method::POST,
            &["api", "v1", "instruments"],
            &[],
            Some(self.body(&body)?),
        )
        .await
    }
    pub async fn configure_candles(
        &self,
        id: market_types::InstrumentId,
        rev: u64,
        cfg: &market_types::Settings,
    ) -> Result<market_types::CandleSettings, ClientError> {
        let bytes = self
            .raw_if(
                reqwest::Method::PUT,
                &["api", "v1", "instruments", &id.to_string(), "candles"],
                &[],
                Some(self.body(cfg)?),
                Some(rev),
                None,
            )
            .await?;
        serde_json::from_slice(&bytes).map_err(|_| ClientError::Protocol)
    }
    pub async fn import_candles(
        &self,
        batch: &CandleBatch,
    ) -> Result<serde_json::Value, ClientError> {
        self.execute(
            reqwest::Method::POST,
            &["api", "v1", "candles"],
            &[],
            Some(self.body(batch)?),
        )
        .await
    }
    pub async fn candles(
        &self,
        id: market_types::InstrumentId,
        query: &[(String, String)],
    ) -> Result<serde_json::Value, ClientError> {
        self.execute(
            reqwest::Method::GET,
            &["api", "v1", "candles", &id.to_string()],
            query,
            None,
        )
        .await
    }
    pub async fn rebuild_candles(
        &self,
        id: market_types::InstrumentId,
        req: &Rebuild,
    ) -> Result<serde_json::Value, ClientError> {
        self.execute(
            reqwest::Method::POST,
            &["api", "v1", "candles", &id.to_string(), "rebuild"],
            &[],
            Some(self.body(req)?),
        )
        .await
    }
    pub async fn candle_job(&self, job: &str) -> Result<serde_json::Value, ClientError> {
        self.execute(
            reqwest::Method::GET,
            &["api", "v1", "candles", "jobs", job],
            &[],
            None,
        )
        .await
    }
    pub async fn declare_coverage(
        &self,
        id: market_types::InstrumentId,
        req: &DeclareCoverage,
    ) -> Result<serde_json::Value, ClientError> {
        self.execute(
            reqwest::Method::PUT,
            &[
                "api",
                "v1",
                "storage",
                "trades",
                &id.to_string(),
                "coverage",
            ],
            &[],
            Some(self.body(req)?),
        )
        .await
    }
    pub async fn instruments(
        &self,
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<Page<RegisterInstrument>, ClientError> {
        if limit == 0 || cursor.is_some_and(|c| c.len() > 4096) {
            return Err(ClientError::Invalid);
        }
        let mut q = vec![("limit".into(), limit.to_string())];
        if let Some(c) = cursor {
            q.push(("cursor".into(), c.into()));
        }
        let page: Page<RegisterInstrument> = self
            .execute(
                reqwest::Method::GET,
                &["api", "v1", "instruments"],
                &q,
                None,
            )
            .await?;
        if page.items.len() > limit || page.next_cursor.as_ref().is_some_and(|c| c.len() > 4096) {
            return Err(ClientError::Protocol);
        }
        for item in &page.items {
            market_types::InstrumentMetadata::try_from(item.clone())
                .map_err(|_| ClientError::Protocol)?;
        }
        Ok(page)
    }
    pub async fn write_trades(&self, command: &WriteTrades) -> Result<WriteResult, ClientError> {
        command
            .instrument_id
            .parse::<market_types::InstrumentId>()
            .map_err(|_| ClientError::Invalid)?;
        for row in &command.trades {
            if row.quantity.0 <= 0 || row.trade_id.is_empty() {
                return Err(ClientError::Invalid);
            }
            if row.trade_id.len() > self.max_request {
                return Err(ClientError::Limit);
            }
        }
        let response: WriteResult = self
            .execute(
                reqwest::Method::POST,
                &["api", "v1", "trades"],
                &[],
                Some(self.body(command)?),
            )
            .await?;
        if response.accepted != command.trades.len()
            || response.rejected != 0
            || response.durability != "buffered"
        {
            return Err(ClientError::Protocol);
        }
        Ok(response)
    }
    pub async fn trades(
        &self,
        id: market_types::InstrumentId,
        query: &TradeQuery,
    ) -> Result<TradePage, ClientError> {
        if query.from >= query.to
            || query.limit == 0
            || query.cursor.as_ref().is_some_and(|c| c.len() > 4096)
            || query.columns.as_ref().is_some_and(|c| {
                c.is_empty()
                    || c.len() > 8
                    || c.iter().any(|s| {
                        !matches!(
                            s.as_str(),
                            "exchange_ts"
                                | "receive_ts"
                                | "price"
                                | "quantity"
                                | "side"
                                | "trade_id"
                                | "trade_type"
                                | "sequence_id"
                        )
                    })
            })
        {
            return Err(ClientError::Invalid);
        }
        let mut q = vec![
            ("from".into(), query.from.to_string()),
            ("to".into(), query.to.to_string()),
            ("limit".into(), query.limit.to_string()),
        ];
        if let Some(c) = &query.columns {
            q.push(("columns".into(), c.join(",")));
        }
        if let Some(c) = &query.cursor {
            q.push(("cursor".into(), c.clone()));
        }
        let page: TradePage = self
            .execute(
                reqwest::Method::GET,
                &["api", "v1", "trades", &id.to_string()],
                &q,
                None,
            )
            .await?;
        if page.instrument_id != id.to_string()
            || page.count != page.trades.len()
            || page.count > query.limit
        {
            return Err(ClientError::Protocol);
        }
        let expected = query.columns.clone().unwrap_or_else(|| {
            [
                "exchange_ts",
                "receive_ts",
                "price",
                "quantity",
                "side",
                "trade_id",
            ]
            .into_iter()
            .map(String::from)
            .collect()
        });
        if page.columns != expected || page.next_cursor.as_ref().is_some_and(|c| c.len() > 4096) {
            return Err(ClientError::Protocol);
        }
        validate_rows(&page.trades, &page.columns)?;
        Ok(page)
    }
    /// Typed transport-neutral JSON inspection, covering every storage route.
    pub async fn inspect(
        &self,
        path: &[&str],
        query: &[(String, String)],
    ) -> Result<serde_json::Value, ClientError> {
        if path.first() != Some(&"storage") {
            return Err(ClientError::Invalid);
        }
        let mut full = vec!["api", "v1"];
        full.extend_from_slice(path);
        self.execute(reqwest::Method::GET, &full, query, None).await
    }
    pub async fn flush(
        &self,
        id: Option<market_types::InstrumentId>,
    ) -> Result<serde_json::Value, ClientError> {
        self.execute(
            reqwest::Method::POST,
            &["api", "v1", "storage", "flush"],
            &[],
            Some(self.body(&Flush {
                instrument_id: id.map(|v| v.to_string()),
            })?),
        )
        .await
    }
    pub async fn metrics(&self) -> Result<String, ClientError> {
        String::from_utf8(
            self.raw(reqwest::Method::GET, &["metrics"], &[], None)
                .await?,
        )
        .map_err(|_| ClientError::Protocol)
    }
    pub async fn ingest_stats(&self) -> Result<serde_json::Value, ClientError> {
        self.execute(
            reqwest::Method::GET,
            &["api", "v1", "storage", "ingest", "stats"],
            &[],
            None,
        )
        .await
    }
    pub async fn openapi(&self) -> Result<serde_json::Value, ClientError> {
        self.execute(reqwest::Method::GET, &["openapi.json"], &[], None)
            .await
    }
    pub async fn health(&self, ready: bool) -> Result<serde_json::Value, ClientError> {
        self.execute(
            reqwest::Method::GET,
            &["health", if ready { "ready" } else { "live" }],
            &[],
            None,
        )
        .await
    }
}
fn validate_rows(rows: &[ProjectedTrade], columns: &[String]) -> Result<(), ClientError> {
    if columns.is_empty() || columns.len() > 8 {
        return Err(ClientError::Protocol);
    }
    let mut names = std::collections::BTreeSet::new();
    for name in columns {
        if !matches!(
            name.as_str(),
            "exchange_ts"
                | "receive_ts"
                | "price"
                | "quantity"
                | "side"
                | "trade_id"
                | "trade_type"
                | "sequence_id"
        ) || !names.insert(name.as_str())
        {
            return Err(ClientError::Protocol);
        }
    }
    for r in rows {
        for (name, present) in [
            ("exchange_ts", r.exchange_ts.is_some()),
            ("receive_ts", r.receive_ts.is_some()),
            ("price", r.price.is_some()),
            ("quantity", r.quantity.is_some()),
            ("side", r.side.is_some()),
            ("trade_id", r.trade_id.is_some()),
            ("trade_type", r.trade_type.is_some()),
            ("sequence_id", r.sequence_id.is_some()),
        ] {
            if names.contains(name) != present {
                return Err(ClientError::Protocol);
            }
        }
        if r.quantity.is_some_and(|q| q.0 <= 0) || r.trade_id.as_ref().is_some_and(String::is_empty)
        {
            return Err(ClientError::Protocol);
        }
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    fn config() -> ClientConfig {
        ClientConfig {
            base_url: "http://127.0.0.1:8080".into(),

            timeout: Duration::from_secs(2),
            max_request_bytes: 1024,
            max_response_bytes: 1024,
            max_concurrent_requests: 1,
        }
    }
    #[test]
    fn client_config_rejects_ambiguous_urls_credentials_and_unbounded_limits() {
        for url in [
            "file:///tmp/x",
            "http://user:secret@localhost",
            "http://localhost/api",
            "http://localhost/?x=1",
        ] {
            let mut c = config();
            c.base_url = url.into();
            assert!(Client::new(c).is_err());
        }
        let mut c = config();
        c.max_concurrent_requests = 0;
        assert!(Client::new(c).is_err());
    }
    #[test]
    fn response_projection_and_domain_values_are_checked() {
        assert!(validate_rows(&[ProjectedTrade::default()], &["price".into()]).is_err());
        let r = ProjectedTrade {
            price: Some(Decimal(i64::MIN)),
            ..Default::default()
        };
        assert!(validate_rows(&[r], &["price".into()]).is_ok());
        assert!(validate_rows(&[], &["price".into(), "price".into()]).is_err());
    }
    async fn scripted(
        responses: Vec<(&'static str, &'static str)>,
    ) -> (Client, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            for (path, body) in responses {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut bytes = [0; 8192];
                let mut used = 0;
                while used < bytes.len() && !bytes[..used].windows(4).any(|w| w == b"\r\n\r\n") {
                    let n = socket.read(&mut bytes[used..]).await.unwrap();
                    assert!(n > 0);
                    used += n;
                }
                let end = bytes[..used]
                    .windows(4)
                    .position(|w| w == b"\r\n\r\n")
                    .unwrap()
                    + 4;
                let request = std::str::from_utf8(&bytes[..end]).unwrap();
                assert!(request.lines().next().unwrap().contains(path));
                let length = request
                    .lines()
                    .find_map(|line| {
                        line.split_once(':')
                            .filter(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                            .map(|(_, v)| v.trim().parse::<usize>().unwrap())
                    })
                    .unwrap_or(0);
                assert!(end + length <= bytes.len());
                while used < end + length {
                    let n = socket.read(&mut bytes[used..end + length]).await.unwrap();
                    assert!(n > 0);
                    used += n;
                }
                let text = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                socket.write_all(text.as_bytes()).await.unwrap();
            }
        });
        let client = Client::new(ClientConfig {
            base_url,
            timeout: Duration::from_secs(2),
            ..config()
        })
        .unwrap();
        (client, server)
    }
    #[tokio::test]
    async fn every_client_operation_encodes_requests_and_decodes_bounded_responses() {
        const INSTRUMENT: &str =
            r#"{"uuid":"019b2a1c-7f10-7000-8000-123456789abc","price_scale":8,"quantity_scale":6}"#;
        let (client,server)=scripted(vec![("/api/v1/instruments",INSTRUMENT),("/api/v1/instruments/",INSTRUMENT),("/api/v1/instruments?",r#"{"items":[],"next_cursor":null}"#),("/api/v1/trades",r#"{"accepted":1,"rejected":0,"durability":"buffered"}"#),("/api/v1/trades/",r#"{"instrument_id":"019b2a1c-7f10-7000-8000-123456789abc","count":1,"columns":["price"],"trades":[{"price":"-9223372036854775808"}],"next_cursor":null}"#),("/api/v1/storage/stats",r#"{"committed_rows":"1"}"#),("/api/v1/storage/flush",r#"{"status":"flushed","sync_on_flush":false}"#),("/health/ready",r#"{"status":"ready"}"#),("/metrics","mdse_requests_total 1\n"),("/openapi.json",r#"{"openapi":"3.1.0"}"#)]).await;
        let registration: market_protocol::RegisterInstrument =
            serde_json::from_str(INSTRUMENT).unwrap();
        let id = registration.uuid.parse().unwrap();
        assert_eq!(
            client.register_instrument(&registration).await.unwrap(),
            registration
        );
        assert_eq!(client.instrument(id).await.unwrap(), registration);
        assert!(client.instruments(1, None).await.unwrap().items.is_empty());
        let trade = market_protocol::TradeRecord {
            trade_type: None,
            alias: None,
            sequence_id: None,
            exchange_ts: Decimal(0),
            receive_ts: Decimal(0),
            price: Decimal(i64::MIN),
            quantity: Decimal(1),
            side: Side::Buy,
            trade_id: "ą".into(),
        };
        assert_eq!(
            client
                .write_trades(&WriteTrades {
                    instrument_id: registration.uuid,
                    trades: vec![trade]
                })
                .await
                .unwrap()
                .accepted,
            1
        );
        assert_eq!(
            client
                .trades(
                    id,
                    &TradeQuery {
                        from: 0,
                        to: 1,
                        columns: Some(vec!["price".into()]),
                        limit: 1,
                        cursor: None
                    }
                )
                .await
                .unwrap()
                .trades[0]
                .price,
            Some(Decimal(i64::MIN))
        );
        assert_eq!(
            client.inspect(&["storage", "stats"], &[]).await.unwrap()["committed_rows"],
            "1"
        );
        client.flush(None).await.unwrap();
        assert_eq!(client.health(true).await.unwrap()["status"], "ready");
        assert!(
            client
                .metrics()
                .await
                .unwrap()
                .contains("mdse_requests_total")
        );
        assert_eq!(client.openapi().await.unwrap()["openapi"], "3.1.0");
        server.await.unwrap();
    }
    #[tokio::test]
    async fn invalid_projection_and_oversized_query_are_rejected_without_retrying() {
        let (client,server)=scripted(vec![("/api/v1/trades/",r#"{"instrument_id":"019b2a1c-7f10-7000-8000-123456789abc","count":0,"columns":["side"],"trades":[],"next_cursor":null}"#)]).await;
        let id = "019b2a1c-7f10-7000-8000-123456789abc".parse().unwrap();
        assert!(matches!(
            client
                .trades(
                    id,
                    &TradeQuery {
                        from: 0,
                        to: 1,
                        columns: Some(vec!["price".into()]),
                        limit: 1,
                        cursor: None
                    }
                )
                .await,
            Err(ClientError::Protocol)
        ));
        server.await.unwrap();
        assert!(matches!(
            client
                .inspect(
                    &["storage", "stats"],
                    &[("cursor".into(), "x".repeat(9000))]
                )
                .await,
            Err(ClientError::Limit)
        ));
        assert!(matches!(
            client.instruments(1, Some(&"x".repeat(4097))).await,
            Err(ClientError::Invalid)
        ));
    }

    #[tokio::test]
    async fn instrument_responses_validate_identity_scales_and_page_bounds() {
        const GOOD: &str =
            r#"{"uuid":"019b2a1c-7f10-7000-8000-123456789abc","price_scale":8,"quantity_scale":6}"#;
        const WRONG: &str =
            r#"{"uuid":"019b2a1c-7f10-7000-8000-123456789abd","price_scale":8,"quantity_scale":6}"#;
        const BAD_SCALE: &str = r#"{"uuid":"019b2a1c-7f10-7000-8000-123456789abc","price_scale":19,"quantity_scale":6}"#;
        let (client, server) = scripted(vec![
            ("/api/v1/instruments", WRONG),
            ("/api/v1/instruments", BAD_SCALE),
            ("/api/v1/instruments/", WRONG),
            ("/api/v1/instruments/", BAD_SCALE),
            ("/api/v1/instruments?", r#"{"items":[{"uuid":"invalid","price_scale":8,"quantity_scale":6}],"next_cursor":null}"#),
            ("/api/v1/instruments?", r#"{"items":[{"uuid":"019b2a1c-7f10-7000-8000-123456789abc","price_scale":8,"quantity_scale":6},{"uuid":"019b2a1c-7f10-7000-8000-123456789abd","price_scale":8,"quantity_scale":6}],"next_cursor":null}"#),
        ]).await;
        let registration: RegisterInstrument = serde_json::from_str(GOOD).unwrap();
        let id = registration.uuid.parse().unwrap();
        for _ in 0..2 {
            assert!(matches!(
                client.register_instrument(&registration).await,
                Err(ClientError::Protocol)
            ));
        }
        for _ in 0..2 {
            assert!(matches!(
                client.instrument(id).await,
                Err(ClientError::Protocol)
            ));
        }
        for _ in 0..2 {
            assert!(matches!(
                client.instruments(1, None).await,
                Err(ClientError::Protocol)
            ));
        }
        server.await.unwrap();
    }

    #[tokio::test]
    async fn successful_write_acknowledgment_covers_exactly_the_submitted_batch() {
        let (client, server) = scripted(vec![
            (
                "/api/v1/trades",
                r#"{"accepted":0,"rejected":0,"durability":"buffered"}"#,
            ),
            (
                "/api/v1/trades",
                r#"{"accepted":2,"rejected":0,"durability":"buffered"}"#,
            ),
            (
                "/api/v1/trades",
                r#"{"accepted":1,"rejected":1,"durability":"buffered"}"#,
            ),
            (
                "/api/v1/trades",
                r#"{"accepted":1,"rejected":0,"durability":"durable"}"#,
            ),
        ])
        .await;
        let command = WriteTrades {
            instrument_id: "019b2a1c-7f10-7000-8000-123456789abc".into(),
            trades: vec![TradeRecord {
                trade_type: None,
                alias: None,
                sequence_id: None,
                exchange_ts: Decimal(0),
                receive_ts: Decimal(1),
                price: Decimal(i64::MIN),
                quantity: Decimal(1),
                side: Side::Buy,
                trade_id: "ą".into(),
            }],
        };
        for _ in 0..4 {
            assert!(matches!(
                client.write_trades(&command).await,
                Err(ClientError::Protocol)
            ));
        }
        server.await.unwrap();
    }
}
