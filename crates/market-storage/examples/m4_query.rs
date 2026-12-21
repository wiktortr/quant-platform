//! Disposable embedded-engine correctness example, not a performance benchmark.
use market_storage::{
    EngineConfig, MaintenanceConfig, StorageConfig, StorageEngine, TradesConfig,
    query::{Column, Projection, Query},
};
use market_types::{FixedPoint, InstrumentMetadata, Scale, Timestamp, Trade, TradeSide};
#[derive(serde::Deserialize)]
struct Defaults {
    storage: StorageConfig,
    maintenance: MaintenanceConfig,
    datasets: Datasets,
}
#[derive(serde::Deserialize)]
struct Datasets {
    trades: TradesConfig,
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let defaults: Defaults = toml::from_str(include_str!("../../../configs/default.toml"))?;
    let headroom = defaults.maintenance.min_free_disk_mb;
    let mut config = EngineConfig {
        storage: defaults.storage,
        trades: defaults.datasets.trades,
        max_batch_rows: 1000,
        queue_capacity: 8,
    };
    config.storage.data_dir = root
        .path()
        .to_str()
        .ok_or("non-UTF-8 example directory")?
        .into();
    config.trades.retention.enabled = false;
    let metadata = InstrumentMetadata {
        uuid: "019b2a1c-7f10-7000-8000-123456789abc".parse()?,
        price_scale: Scale::new(8)?,
        quantity_scale: Scale::new(6)?,
    };
    let engine = StorageEngine::open_with_disk_headroom(config.clone(), headroom)?;
    engine.register_instrument(metadata)?;
    let mut rows = Vec::new();
    for (index, ts) in [3, 1, 1, 2, 0].into_iter().enumerate() {
        rows.push(Trade::new(
            Timestamp(ts),
            Timestamp(index as i64),
            FixedPoint(-(index as i64)),
            FixedPoint(1),
            TradeSide::Buy,
            format!("source-{index}-ą"),
            256,
        )?);
    }
    engine.append_trades(metadata.uuid, &rows)?;
    let query = Query {
        from: 0,
        to: 4,
        columns: Projection::new(&[Column::ExchangeTs, Column::Price])?,
        limit: 10,
        max_bytes: 8192,
        cursor: None,
    };
    let snapshot = engine.snapshot_trades(metadata.uuid, 0, 4)?;
    let buffered = snapshot.scan(query.clone())?;
    engine.seal(metadata.uuid)?;
    let sealed = engine.scan_trades(metadata.uuid, query.clone())?;
    if buffered.rows != sealed.rows
        || sealed.rows.len() != 5
        || sealed.diagnostics.mapped_opens == 0
    {
        return Err("M4 snapshot/mmap validation failed".into());
    }
    drop(snapshot);
    engine.shutdown()?;
    let reopened = StorageEngine::open_with_disk_headroom(config, headroom)?;
    let mut request = query;
    request.limit = 2;
    let mut count = 0;
    loop {
        let page = reopened.scan_trades(metadata.uuid, request.clone())?;
        count += page.rows.len();
        request.cursor = page.next_cursor.clone();
        if request.cursor.is_none() {
            break;
        }
    }
    reopened.shutdown()?;
    println!(
        "M4: {count} chronological projected rows; RAM/sealed snapshot agreement, read-only mmap and restart pagination verified. Temporary files removed on exit."
    );
    Ok(())
}
