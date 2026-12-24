//! Storage configuration primitives.
use serde::Deserialize;
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ConfigError {
    #[error(
        "invalid duration: expected integer with ns/us/ms/s/m/h/d/w suffix within i64 nanoseconds"
    )]
    InvalidDuration,
    #[error("invalid configuration: {0}")]
    Invalid(String),
}

/// Checked nanosecond duration, bounded to the persistent signed timestamp range.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub struct DurationNs(pub(crate) u64);
impl DurationNs {
    pub fn get(self) -> u64 {
        self.0
    }
}
impl TryFrom<String> for DurationNs {
    type Error = ConfigError;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        let split = value
            .find(|c: char| !c.is_ascii_digit())
            .ok_or(ConfigError::InvalidDuration)?;
        let (number, unit) = value.split_at(split);
        let multiplier = match unit {
            "ns" => 1,
            "us" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            "d" => 86_400_000_000_000,
            "w" => 604_800_000_000_000,
            _ => return Err(ConfigError::InvalidDuration),
        };
        let ns = number
            .parse::<u64>()
            .ok()
            .and_then(|n| n.checked_mul(multiplier))
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or(ConfigError::InvalidDuration)?;
        Ok(Self(ns))
    }
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageConfig {
    pub data_dir: String,
    pub memory_budget_mb: u64,
    pub maintenance_memory_reserve_mb: u64,
    pub max_active_buffers: u64,
    pub max_open_files: u64,
    pub max_mapped_files: u64,
    pub read_mode: String,
    pub sync_on_flush: bool,
    pub sync_on_seal: bool,
    pub shutdown_timeout: DurationNs,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TradesConfig {
    pub enabled: bool,
    pub layout_version: u64,
    pub schema_version: u64,
    pub format_version: u64,
    pub max_trade_id_bytes: u64,
    pub partitioning: PartitioningConfig,
    pub buffer: BufferConfig,
    pub segment: SegmentConfig,
    pub compression: CompressionConfig,
    pub retention: RetentionConfig,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitioningConfig {
    pub interval: DurationNs,
    pub timezone: String,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BufferConfig {
    pub max_rows: u64,
    pub max_size_mb: u64,
    pub flush_interval: DurationNs,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SegmentConfig {
    pub max_rows: u64,
    pub max_size_mb: u64,
    pub max_duration: DurationNs,
    pub block_rows: u64,
    pub sort_on_seal: bool,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompressionConfig {
    pub enabled: bool,
    pub codec: String,
    pub level: u64,
    pub delay: DurationNs,
    pub check_interval: DurationNs,
    pub workers: u64,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionConfig {
    pub enabled: bool,
    pub duration: DurationNs,
    pub check_interval: DurationNs,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintenanceConfig {
    pub max_pending_tasks: u64,
    pub min_free_disk_mb: u64,
    pub cleanup_interval: DurationNs,
}

impl Default for MaintenanceConfig {
    fn default() -> Self {
        Self {
            max_pending_tasks: 64,
            min_free_disk_mb: 128,
            cleanup_interval: DurationNs(300_000_000_000),
        }
    }
}

/// Check MiB conversion before use in resource accounting.
pub fn mib_bytes(value: u64) -> Result<u64, ConfigError> {
    value
        .checked_mul(1_048_576)
        .ok_or_else(|| ConfigError::Invalid("MiB size overflow".into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn duration_units_and_overflow() {
        for (text, ns) in [
            ("1ns", 1),
            ("1us", 1000),
            ("1ms", 1_000_000),
            ("1s", 1_000_000_000),
            ("1m", 60_000_000_000),
            ("1h", 3_600_000_000_000),
            ("1d", 86_400_000_000_000),
            ("1w", 604_800_000_000_000),
            ("0s", 0),
        ] {
            assert_eq!(DurationNs::try_from(text.to_owned()).unwrap().get(), ns);
        }
        for text in [
            "",
            "1",
            "-1s",
            "1.5s",
            "1y",
            " 1s",
            "1 s",
            "18446744073709551615w",
            "9223372036854775808ns",
        ] {
            assert!(DurationNs::try_from(text.to_owned()).is_err(), "{text}");
        }
        assert!(mib_bytes(u64::MAX).is_err());
    }
}
