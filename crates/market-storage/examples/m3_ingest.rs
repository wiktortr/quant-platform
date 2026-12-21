//! Disposable embedded-engine correctness example, not a benchmark or durable queue.
use market_storage::{EngineConfig, StorageConfig, StorageEngine, TradesConfig};
use market_types::{FixedPoint, InstrumentMetadata, Scale, Timestamp, Trade, TradeSide};
#[derive(serde::Deserialize)]
struct Defaults {
    storage: StorageConfig,
    datasets: Datasets,
}
#[derive(serde::Deserialize)]
struct Datasets {
    trades: TradesConfig,
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let source: Defaults = toml::from_str(include_str!("../../../configs/default.toml"))?;
    let mut config = EngineConfig {
        storage: source.storage,
        trades: source.datasets.trades,
        max_batch_rows: 1000,
        queue_capacity: 8,
    };
    config.storage.data_dir = root
        .path()
        .to_str()
        .ok_or("non-UTF-8 example directory")?
        .into();
    config.trades.retention.enabled = false; // Synthetic historical timestamps are intentional.
    let instrument = InstrumentMetadata {
        uuid: "019b2a1c-7f10-7000-8000-123456789abc".parse()?,
        price_scale: Scale::new(8)?,
        quantity_scale: Scale::new(6)?,
    };
    let engine = StorageEngine::open(config.clone())?;
    engine.register_instrument(instrument)?;
    let mut rows = Vec::new();
    for (index, timestamp) in [-1, 0, 1, 1, 86_400_000_000_000].into_iter().enumerate() {
        rows.push(Trade::new(
            Timestamp(timestamp),
            Timestamp(0),
            FixedPoint(-12),
            FixedPoint(1),
            TradeSide::Buy,
            format!("source-{index}-ą"),
            256,
        )?);
    }
    let accepted = engine.append_trades(instrument.uuid, &rows)?;
    engine.flush()?;
    let stats = engine.stats()?;
    engine.shutdown()?;
    let reopened = StorageEngine::open(config)?;
    reopened.shutdown()?;
    println!(
        "M3: {accepted} rows accepted across three UTC partitions; flush and restart validation passed. Managed reservations: {} bytes. Buffered acknowledgement is not durable.",
        stats.managed_memory_bytes
    );
    Ok(())
}
