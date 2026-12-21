//! Disposable correctness demonstration, not a compression benchmark.
use market_storage::{
    EngineConfig, MaintenanceConfig, StorageConfig, StorageEngine, TradesConfig,
    query::{Projection, Query},
};
use market_types::{FixedPoint, InstrumentMetadata, Scale, Timestamp, Trade, TradeSide};
use std::time::{Duration, Instant};
#[derive(serde::Deserialize)]
struct Defaults {
    storage: StorageConfig,
    datasets: Datasets,
    maintenance: MaintenanceConfig,
}
#[derive(serde::Deserialize)]
struct Datasets {
    trades: TradesConfig,
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let defaults: Defaults = toml::from_str(include_str!("../../../configs/default.toml"))?;
    let mut config = EngineConfig {
        storage: defaults.storage,
        trades: defaults.datasets.trades,
        max_batch_rows: 1000,
        queue_capacity: 8,
    };
    config.storage.data_dir = root.path().to_str().ok_or("non-UTF8 example root")?.into();
    config.trades.retention.enabled = false; // Historical synthetic timestamps are intentional.
    config.trades.compression.delay = "0s".to_owned().try_into()?;
    config.trades.compression.check_interval = "10ms".to_owned().try_into()?;
    let options = defaults.maintenance;
    let engine = StorageEngine::open_with_maintenance(config.clone(), options.clone())?;
    let metadata = InstrumentMetadata {
        uuid: "019b2a1c-7f10-7000-8000-123456789abc".parse()?,
        price_scale: Scale::new(8)?,
        quantity_scale: Scale::new(6)?,
    };
    engine.register_instrument(metadata)?;
    let mut rows = Vec::new();
    for (i, ts) in [3, 1, 1, 2].into_iter().enumerate() {
        rows.push(Trade::new(
            Timestamp(ts),
            Timestamp(i as i64),
            FixedPoint(-12),
            FixedPoint(1),
            TradeSide::Buy,
            format!("ą-{i}"),
            256,
        )?);
    }
    engine.append_trades(metadata.uuid, &rows)?;
    let query = Query {
        from: 0,
        to: 4,
        columns: Projection::ALL,
        limit: 10,
        max_bytes: 8192,
        cursor: None,
    };
    let snapshot = engine.snapshot_trades(metadata.uuid, 0, 4)?;
    let expected = snapshot.scan(query.clone())?;
    engine.seal(metadata.uuid)?;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let stats = engine.stats()?;
        if let Some(error) = stats.maintenance_error {
            return Err(error.into());
        }
        if stats.compression_completed == 1 {
            break;
        }
        if Instant::now() > deadline {
            return Err("compression deadline exceeded".into());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    if engine.scan_trades(metadata.uuid, query.clone())?.rows != expected.rows
        || snapshot.scan(query.clone())?.rows != expected.rows
    {
        return Err("compression changed the query result".into());
    }
    drop(snapshot);
    engine.shutdown()?;
    let reopened = StorageEngine::open_with_maintenance(config, options)?;
    if reopened.scan_trades(metadata.uuid, query)?.rows != expected.rows {
        return Err("compressed restart changed the query result".into());
    }
    reopened.shutdown()?;
    println!(
        "M5: four exact chronological rows; background Zstd, pinned reader and compressed restart verified. Temporary files removed on exit."
    );
    Ok(())
}
