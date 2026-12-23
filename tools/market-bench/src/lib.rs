pub mod generator;
pub mod latency;
pub mod workload;
use generator::Order;
use serde::{Deserialize, Serialize};
pub type Error = Box<dyn std::error::Error + Send + Sync>;
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Options {
    pub rows: u64,
    pub batch: usize,
    pub instruments: usize,
    pub seed: u64,
    pub ordering: Order,
    pub mode: String,
    pub read_mode: String,
    pub projection: String,
    pub query_rows: usize,
    pub page_rows: usize,
    pub repeats: usize,
    pub block_rows: u64,
    pub compression_level: u64,
    pub sync_on_flush: bool,
    pub memory_mb: u64,
    pub maintenance_mb: u64,
    pub partition_seconds: u64,
    pub segment_rows: u64,
    pub range_percent: u64,
    pub reference_memory_mb: u64,
    pub max_mixed_rows: u64,
    pub duration_seconds: u64,
    pub maintenance_timeout_seconds: u64,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            rows: 100_000,
            batch: 1000,
            instruments: 1,
            seed: 42,
            ordering: Order::Mixed,
            mode: "storage".into(),
            read_mode: "mmap".into(),
            projection: "ts-price".into(),
            query_rows: 1000,
            page_rows: 8192,
            repeats: 5,
            block_rows: 8192,
            compression_level: 0,
            sync_on_flush: false,
            memory_mb: 256,
            maintenance_mb: 96,
            partition_seconds: 3600,
            segment_rows: 1_000_000,
            range_percent: 100,
            reference_memory_mb: 256,
            max_mixed_rows: 100_000,
            duration_seconds: 2,
            maintenance_timeout_seconds: 300,
        }
    }
}
impl Options {
    pub fn validate(&self) -> Result<(), Error> {
        if self.rows == 0
            || self.rows > 100_000_000
            || self.batch == 0
            || self.batch > 100_000
            || self.instruments == 0
            || self.instruments > 100
            || !matches!(self.mode.as_str(), "storage" | "write" | "mixed" | "rest")
            || !matches!(self.read_mode.as_str(), "mmap" | "buffered")
            || !matches!(self.projection.as_str(), "price" | "ts-price" | "all")
            || self.query_rows == 0
            || self.query_rows > 1_000_000
            || self.page_rows == 0
            || self.page_rows > 100_000
            || self.repeats == 0
            || self.repeats > 100
            || self.block_rows == 0
            || self.block_rows > 65536
            || !matches!(self.compression_level, 0 | 1 | 3 | 6)
            || self.partition_seconds == 0
            || self.partition_seconds > 86400
            || self.segment_rows == 0
            || self.range_percent == 0
            || self.range_percent > 100
            || self.reference_memory_mb == 0
            || self.reference_memory_mb > 4096
            || self.max_mixed_rows == 0
            || self.max_mixed_rows > 1_000_000
            || self.duration_seconds == 0
            || self.duration_seconds > 60
            || self.maintenance_timeout_seconds == 0
            || self.maintenance_timeout_seconds > 600
        {
            return Err("invalid bounded benchmark options".into());
        }
        let reference = self.rows.checked_mul(16).ok_or("reference overflow")?;
        if reference > market_storage::mib_bytes(self.reference_memory_mb)? {
            return Err("reference indices exceed configured benchmark memory bound".into());
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounds_reject_unbounded_work_before_mutation() {
        let mut o = Options::default();
        o.validate().unwrap();
        o.rows = u64::MAX;
        assert!(o.validate().is_err());
        o = Options::default();
        o.instruments = 101;
        assert!(o.validate().is_err());
        o = Options::default();
        o.reference_memory_mb = 1;
        o.rows = 1_000_000;
        assert!(o.validate().is_err());
        assert!(toml::from_str::<Options>("typo=1").is_err());
    }
}
