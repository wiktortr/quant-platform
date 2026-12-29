//! Configuration and bounded REST lifecycle.
mod events;
pub mod http;
mod inspect;
pub mod runtime;
use market_storage::{
    ConfigError, DurationNs, MaintenanceConfig, StorageConfig, TradesConfig, mib_bytes,
};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    ffi::OsString,
    net::IpAddr,
    path::{Path, PathBuf},
};
use thiserror::Error;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Events {
    pub zeromq: EventsConfig,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventsConfig {
    pub bind: String,
    pub connect: String,
    pub max_queue_messages: usize,
    pub max_queue_bytes: usize,
    pub max_frame_bytes: usize,
    pub send_hwm: i32,
    pub receive_hwm: i32,
    pub send_timeout: DurationNs,
    pub shutdown_timeout: DurationNs,
}
const DEFAULTS: &str = include_str!("../../../configs/default.toml");
const MAX_CONFIG_BYTES: u64 = 1_048_576;

#[derive(Debug, Error)]
pub enum BootstrapError {
    #[error("could not read configuration: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid TOML configuration: {0}")]
    Toml(#[from] toml::de::Error),
    #[error(transparent)]
    Validation(#[from] ConfigError),
    #[error("invalid environment override: {0}")]
    Environment(String),
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub ingest: http::ingest::IngestConfig,
    pub events: Events,
    pub server: ServerConfig,
    pub storage: StorageConfig,
    pub datasets: DatasetsConfig,
    pub maintenance: MaintenanceConfig,
    pub logging: LoggingConfig,
    pub metrics: MetricsConfig,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    pub host: String,
    pub port: u64,
    pub max_request_bytes: u64,
    pub max_response_bytes: u64,
    pub max_batch_rows: u64,
    pub max_query_rows: u64,
    pub default_query_rows: u64,
    pub max_inspection_items: u64,
    pub max_concurrent_requests: u64,
    pub max_concurrent_queries: u64,
    pub request_timeout: DurationNs,
    pub allow_unauthenticated_non_loopback: bool,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatasetsConfig {
    pub candles: market_storage::engine::candles::CandleConfig,
    pub trades: TradesConfig,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoggingConfig {
    pub level: String,
    pub format: String,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricsConfig {
    pub enabled: bool,
}

fn invalid(message: &str) -> BootstrapError {
    ConfigError::Invalid(message.into()).into()
}

impl Config {
    /// Injected environment makes precedence tests deterministic and avoids global mutations.
    /// Selected files must exist. `None` uses the documented default file path.
    pub fn load(
        path: Option<&Path>,
        environment: impl IntoIterator<Item = (OsString, OsString)>,
    ) -> Result<Self, BootstrapError> {
        let env: BTreeMap<_, _> = environment.into_iter().collect();
        let selected = path
            .map(Path::to_path_buf)
            .or_else(|| {
                env.get(&OsString::from("MARKET_CONFIG_PATH"))
                    .map(PathBuf::from)
            })
            .unwrap_or_else(|| PathBuf::from("configs/default.toml"));
        use std::io::Read;
        let file = std::fs::File::open(selected)?;
        let mut text = String::new();
        file.take(MAX_CONFIG_BYTES + 1).read_to_string(&mut text)?;
        if text.len() as u64 > MAX_CONFIG_BYTES {
            return Err(invalid("configuration file exceeds 1 MiB"));
        }
        Self::from_toml(&text, env)
    }

    /// Merge defaults, partial TOML, then MARKET__ overrides; unknown keys fail.
    /// The bearer token is consulted only for listener policy and is never retained or printed.
    pub fn from_toml(
        text: &str,
        environment: impl IntoIterator<Item = (OsString, OsString)>,
    ) -> Result<Self, BootstrapError> {
        if text.len() as u64 > MAX_CONFIG_BYTES {
            return Err(invalid("configuration file exceeds 1 MiB"));
        }
        let mut value: toml::Value = toml::from_str(DEFAULTS)?;
        merge(&mut value, toml::from_str(text)?);
        let mut token_present = false;
        for (key, raw) in environment {
            if key == "MARKET_API_TOKEN" {
                token_present = !raw.is_empty();
                continue;
            }
            let Some(key) = key.to_str() else {
                continue;
            };
            let Some(suffix) = key.strip_prefix("MARKET__") else {
                continue;
            };
            let path: Vec<_> = suffix.split("__").map(str::to_ascii_lowercase).collect();
            let mut slot = &mut value;
            for part in &path {
                slot = slot
                    .get_mut(part)
                    .ok_or_else(|| BootstrapError::Environment(key.into()))?;
            }
            let raw = raw
                .to_str()
                .ok_or_else(|| BootstrapError::Environment(key.into()))?;
            *slot = match slot {
                toml::Value::String(_) => toml::Value::String(raw.into()),
                toml::Value::Integer(_) => toml::Value::Integer(
                    raw.parse()
                        .map_err(|_| BootstrapError::Environment(key.into()))?,
                ),
                toml::Value::Boolean(_) => toml::Value::Boolean(
                    raw.parse()
                        .map_err(|_| BootstrapError::Environment(key.into()))?,
                ),
                _ => return Err(BootstrapError::Environment(key.into())),
            };
        }
        let config: Self = value.try_into()?;
        config.validate(token_present)?;
        Ok(config)
    }

    pub fn validate(&self, token_present: bool) -> Result<(), BootstrapError> {
        if !self.ingest.valid() {
            return Err(invalid("invalid ingest settings"));
        }
        let e = &self.events.zeromq;
        if e.max_queue_messages == 0
            || e.max_queue_messages > 1000000
            || e.max_queue_bytes < e.max_frame_bytes
            || !(1024..=16_777_216).contains(&e.max_frame_bytes)
            || e.send_timeout.get() / 1_000_000 > i32::MAX as u64
            || e.bind.trim().is_empty()
            || e.connect.trim().is_empty()
            || e.send_hwm <= 0
            || e.receive_hwm <= 0
            || e.send_timeout.get() < 1000000
            || e.shutdown_timeout.get() == 0
            || self.datasets.candles.rebuild_workers > 128
            || self.datasets.candles.max_pending_rebuilds > 65536
        {
            return Err(invalid("invalid event or worker budget"));
        }
        for value in [
            self.server.max_request_bytes,
            self.server.max_response_bytes,
            self.server.max_batch_rows,
            self.server.max_query_rows,
            self.server.max_inspection_items,
            self.server.max_concurrent_requests,
            self.server.max_concurrent_queries,
            self.maintenance.max_pending_tasks,
        ] {
            usize::try_from(value).map_err(|_| invalid("resource limit exceeds platform size"))?;
        }
        let server = &self.server;
        let storage = &self.storage;
        let trades = &self.datasets.trades;
        let host: IpAddr = server
            .host
            .parse()
            .map_err(|_| invalid("server.host must be an IP address"))?;
        if !host.is_loopback() && !token_present && !server.allow_unauthenticated_non_loopback {
            return Err(invalid(
                "non-loopback binding requires MARKET_API_TOKEN or explicit isolated-network configuration",
            ));
        }
        if server.port == 0 || server.port > u16::MAX as u64 {
            return Err(invalid("server.port must be 1..=65535"));
        }
        if server.default_query_rows > server.max_query_rows
            || server.max_concurrent_queries > server.max_concurrent_requests
        {
            return Err(invalid(
                "default query rows or concurrent query count exceeds server limits",
            ));
        }
        if storage.data_dir.is_empty() || !matches!(storage.read_mode.as_str(), "mmap" | "buffered")
        {
            return Err(invalid("invalid storage directory or read mode"));
        }
        if !trades.enabled
            || trades.layout_version != 1
            || trades.schema_version != 2
            || trades.format_version != 1
        {
            return Err(invalid(
                "MVP supports enabled trades with layout/schema/format version 1 only",
            ));
        }
        if trades.partitioning.timezone != "UTC"
            || !trades
                .partitioning
                .interval
                .get()
                .is_multiple_of(1_000_000_000)
        {
            return Err(invalid("partition interval must be whole seconds in UTC"));
        }
        if !trades.segment.sort_on_seal || trades.segment.block_rows > u32::MAX as u64 {
            return Err(invalid(
                "stable sorting is required and block_rows must fit u32",
            ));
        }
        if trades.compression.codec != "zstd" || !(1..=22).contains(&trades.compression.level) {
            return Err(invalid("compression requires zstd level 1..=22"));
        }
        if !matches!(
            self.logging.level.as_str(),
            "trace" | "debug" | "info" | "warn" | "error" | "off"
        ) || !matches!(self.logging.format.as_str(), "json" | "text")
        {
            return Err(invalid("invalid logging level or format"));
        }
        let budget = mib_bytes(storage.memory_budget_mb)?;
        let reserve = mib_bytes(storage.maintenance_memory_reserve_mb)?;
        let buffer = mib_bytes(trades.buffer.max_size_mb)?;
        mib_bytes(trades.segment.max_size_mb)?;
        mib_bytes(self.maintenance.min_free_disk_mb)?;
        let foreground = budget
            .checked_sub(reserve)
            .filter(|n| *n > 0)
            .ok_or_else(|| invalid("maintenance reserve must be smaller than memory budget"))?;
        // Logical row size includes the variable ID and offset, not Rust allocation overhead.
        // Runtime memory reservations are implemented alongside the allocator in M3.
        let row = trades
            .max_trade_id_bytes
            .checked_add(41)
            .ok_or_else(|| invalid("record size overflow"))?;
        let query = row
            .checked_mul(server.max_query_rows)
            .and_then(|n| n.checked_mul(server.max_concurrent_queries));
        let batch = row.checked_mul(server.max_batch_rows);
        let foreground_work = query
            .and_then(|q| batch.and_then(|b| q.checked_add(b)))
            .and_then(|n| n.checked_add(buffer));
        if foreground_work.is_none_or(|n| n > foreground) || row > buffer {
            return Err(invalid(
                "buffer, batch and concurrent query payloads must fit foreground budget",
            ));
        }
        let block = row
            .checked_mul(trades.segment.block_rows)
            .and_then(|n| n.checked_add(8));
        if block.is_none_or(|n| n > u32::MAX as u64) {
            return Err(invalid("block exceeds binary frame size limits"));
        }
        if trades.compression.enabled
            && block
                .and_then(|n| n.checked_mul(2))
                .and_then(|n| n.checked_mul(trades.compression.workers))
                .is_none_or(|n| n > reserve)
        {
            return Err(invalid(
                "compression input/output blocks must fit maintenance reserve",
            ));
        }
        if self.server.port == 0
            || self.server.max_request_bytes == 0
            || self.server.max_response_bytes == 0
            || self.server.max_batch_rows == 0
            || self.server.max_query_rows == 0
            || self.server.default_query_rows == 0
            || self.server.max_inspection_items == 0
            || self.server.max_concurrent_requests == 0
            || self.server.max_concurrent_queries == 0
            || self.server.request_timeout.get() == 0
            || self.storage.memory_budget_mb == 0
            || self.storage.maintenance_memory_reserve_mb == 0
            || self.storage.max_active_buffers == 0
            || self.storage.max_open_files == 0
            || self.storage.max_mapped_files == 0
            || self.storage.shutdown_timeout.get() == 0
            || self.datasets.trades.layout_version == 0
            || self.datasets.trades.schema_version == 0
            || self.datasets.trades.format_version == 0
            || self.datasets.trades.max_trade_id_bytes == 0
            || self.maintenance.max_pending_tasks == 0
            || self.maintenance.min_free_disk_mb == 0
            || self.maintenance.cleanup_interval.get() == 0
            || self.datasets.trades.partitioning.interval.get() == 0
            || self.datasets.trades.buffer.max_rows == 0
            || self.datasets.trades.buffer.max_size_mb == 0
            || self.datasets.trades.buffer.flush_interval.get() == 0
            || self.datasets.trades.segment.max_rows == 0
            || self.datasets.trades.segment.max_size_mb == 0
            || self.datasets.trades.segment.max_duration.get() == 0
            || self.datasets.trades.segment.block_rows == 0
            || self.datasets.trades.compression.level == 0
            || self.datasets.trades.compression.check_interval.get() == 0
            || self.datasets.trades.compression.workers == 0
            || self.datasets.trades.retention.duration.get() == 0
            || self.datasets.trades.retention.check_interval.get() == 0
        {
            return Err(invalid(
                "resource limits and operational intervals must be positive",
            ));
        }
        Ok(())
    }
}

fn merge(base: &mut toml::Value, overlay: toml::Value) {
    match (base, overlay) {
        (toml::Value::Table(base), toml::Value::Table(overlay)) => {
            for (key, value) in overlay {
                if let Some(slot) = base.get_mut(&key) {
                    merge(slot, value);
                } else {
                    base.insert(key, value);
                }
            }
        }
        (base, overlay) => *base = overlay,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deployment_example_requires_token_and_preserves_safe_listener_policy() {
        let text = include_str!("../../../configs/production.toml");
        assert!(Config::from_toml(text, []).is_err());
        let environment = [("MARKET_API_TOKEN".into(), "example-test-token".into())];
        let config = Config::from_toml(text, environment).unwrap();
        assert_eq!(config.server.host, "0.0.0.0");
        assert!(!config.server.allow_unauthenticated_non_loopback);
        assert_eq!(config.storage.data_dir, "/var/lib/mdse");
        assert!(config.storage.sync_on_flush && config.storage.sync_on_seal);
        assert_eq!(config.storage.shutdown_timeout.get(), 30_000_000_000);
        assert_eq!(
            config.datasets.trades.partitioning.interval.get(),
            86_400_000_000_000
        );
        assert!(config.datasets.trades.retention.enabled);
        assert!(!format!("{config:?}").contains("example-test-token"));
        assert!(Config::from_toml(text, [("MARKET_API_TOKEN".into(), "".into())]).is_err());
    }

    #[test]
    fn development_example_keeps_history_and_environment_overrides_paths() {
        let text = include_str!("../../../configs/development.toml");
        let config = Config::from_toml(text, []).unwrap();
        assert_eq!(config.server.host, "127.0.0.1");
        assert!(!config.datasets.trades.retention.enabled);
        assert!(!config.storage.sync_on_flush);
        let config = Config::from_toml(
            text,
            [
                (
                    "MARKET__STORAGE__DATA_DIR".into(),
                    "/tmp/example data".into(),
                ),
                ("MARKET__SERVER__PORT".into(), "9090".into()),
            ],
        )
        .unwrap();
        assert_eq!(config.storage.data_dir, "/tmp/example data");
        assert_eq!(config.server.port, 9090);
    }
}
