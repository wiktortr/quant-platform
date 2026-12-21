use market_storage::{
    EngineConfig, MaintenanceConfig, StorageConfig, StorageEngine, StorageError, TradesConfig,
    query::{Column, Projection, Query},
};
use market_types::{FixedPoint, InstrumentMetadata, Scale, Timestamp, Trade, TradeSide};
use std::{
    fs,
    path::Path,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
#[derive(serde::Deserialize)]
struct Defaults {
    storage: StorageConfig,
    datasets: Datasets,
}
#[derive(serde::Deserialize)]
struct Datasets {
    trades: TradesConfig,
}
fn config(root: &Path) -> EngineConfig {
    let source: Defaults = toml::from_str(include_str!("../../../configs/default.toml")).unwrap();
    let mut c = EngineConfig {
        storage: source.storage,
        trades: source.datasets.trades,
        max_batch_rows: 1000,
        queue_capacity: 8,
    };
    c.storage.data_dir = root.to_str().unwrap().into();
    c.storage.memory_budget_mb = 48;
    c.storage.maintenance_memory_reserve_mb = 24;
    c.storage.max_active_buffers = 2;
    c.trades.buffer.max_rows = 32;
    c.trades.buffer.max_size_mb = 1;
    c.trades.segment.block_rows = 2;
    c.trades.segment.max_rows = 4;
    c.trades.buffer.flush_interval = "1h".to_owned().try_into().unwrap();
    c.trades.compression.delay = "0s".to_owned().try_into().unwrap();
    c.trades.compression.check_interval = "10ms".to_owned().try_into().unwrap();
    c.trades.compression.workers = 2;
    c.trades.retention.enabled = false;
    c
}
fn metadata() -> InstrumentMetadata {
    InstrumentMetadata {
        uuid: "019b2a1c-7f10-7000-8000-123456789abc".parse().unwrap(),
        price_scale: Scale::new(8).unwrap(),
        quantity_scale: Scale::new(6).unwrap(),
    }
}
fn row(ts: i64, index: usize) -> Trade {
    Trade::new(
        Timestamp(ts),
        Timestamp(index as i64),
        FixedPoint(i64::MIN + index as i64),
        FixedPoint(i64::MAX),
        TradeSide::Unknown,
        format!("ą-{index}"),
        256,
    )
    .unwrap()
}
fn query(from: i64, to: i64) -> Query {
    Query {
        from,
        to,
        columns: Projection::ALL,
        limit: 100,
        max_bytes: 65536,
        cursor: None,
    }
}
fn open(config: EngineConfig) -> StorageEngine {
    StorageEngine::open_with_maintenance(
        config,
        MaintenanceConfig {
            max_pending_tasks: 2,
            min_free_disk_mb: 1,
            ..MaintenanceConfig::default()
        },
    )
    .unwrap()
}
fn wait_compressed(engine: &StorageEngine, count: usize) {
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        let page = engine.list_segments(metadata().uuid, 0, 100).unwrap();
        let stats = engine.stats().unwrap();
        assert!(stats.compression_pending <= 2);
        assert!(
            stats.maintenance_error.is_none(),
            "{:?}",
            stats.maintenance_error
        );
        if page.items.len() == count && page.items.iter().all(|i| i.metadata.codec == "zstd") {
            break;
        }
        assert!(Instant::now() < until, "compression did not complete");
        std::thread::sleep(Duration::from_millis(10));
    }
}
#[test]
fn background_pool_preserves_snapshots_projection_pagination_and_restart() {
    let root = tempfile::tempdir().unwrap();
    let c = config(root.path());
    let engine = open(c.clone());
    let id = metadata().uuid;
    engine.register_instrument(metadata()).unwrap();
    let rows = (0..12).map(|i| row((i % 5) as i64, i)).collect::<Vec<_>>();
    engine.append_trades(id, &rows).unwrap();
    let old = engine.snapshot_trades(id, 0, 5).unwrap();
    let expected = old.scan(query(0, 5)).unwrap();
    engine.seal(id).unwrap();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for _ in 0..5 {
                assert_eq!(old.scan(query(0, 5)).unwrap().rows, expected.rows);
            }
        });
        wait_compressed(&engine, 3);
    });
    let current = engine.scan_trades(id, query(0, 5)).unwrap();
    assert_eq!(current.rows, expected.rows);
    assert!(engine.stats().unwrap().retired_generations > 0);
    let mut projected = query(0, 5);
    projected.columns = Projection::new(&[Column::Price, Column::TradeId]).unwrap();
    let page = engine.scan_trades(id, projected).unwrap();
    assert!(
        page.rows
            .iter()
            .all(|r| r.exchange_ts.is_none() && r.price.is_some() && r.trade_id.is_some())
    );
    drop(old);
    drop(page);
    drop(current);
    engine.shutdown().unwrap();
    let engine = open(c);
    let mut request = query(0, 5);
    request.limit = 3;
    let mut all = Vec::new();
    loop {
        let page = engine.scan_trades(id, request.clone()).unwrap();
        all.extend(page.rows.clone());
        request.cursor = page.next_cursor.clone();
        if request.cursor.is_none() {
            break;
        }
    }
    assert_eq!(all, expected.rows);
    engine.shutdown().unwrap();
}
fn selected(root: &Path) -> std::path::PathBuf {
    let segment = root.join(format!(
        "datasets/trades/layout_v1/{}/1970-01-01T00-00-00Z/000001",
        metadata().uuid
    ));
    segment.join(fs::read_to_string(segment.join("CURRENT")).unwrap().trim())
}
#[test]
fn corrupted_unselected_compressed_columns_are_not_read_and_restart_reports_corruption() {
    let root = tempfile::tempdir().unwrap();
    let c = config(root.path());
    let engine = open(c.clone());
    let id = metadata().uuid;
    engine.register_instrument(metadata()).unwrap();
    engine.append_trades(id, &[row(1, 0), row(2, 1)]).unwrap();
    engine.seal(id).unwrap();
    wait_compressed(&engine, 1);
    let path = selected(root.path()).join("receive_ts.col.zst");
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] ^= 1;
    fs::write(&path, bytes).unwrap();
    let mut q = query(0, 3);
    q.columns = Projection::new(&[Column::Price]).unwrap();
    assert_eq!(engine.scan_trades(id, q).unwrap().rows.len(), 2);
    assert!(engine.scan_trades(id, query(0, 3)).is_err());
    engine.shutdown().unwrap();
    assert!(StorageEngine::open(c).is_err());
    assert!(path.exists());
}
#[test]
fn startup_retention_keeps_nonexpired_segments_and_rejects_expired_batches() {
    let root = tempfile::tempdir().unwrap();
    let mut c = config(root.path());
    c.trades.compression.enabled = false;
    c.trades.segment.max_rows = 1;
    let now = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    )
    .unwrap();
    let old = now - 10_000_000_000;
    let future = now + 100_000_000_000;
    let engine = open(c.clone());
    let id = metadata().uuid;
    engine.register_instrument(metadata()).unwrap();
    engine
        .append_trades(id, &[row(old, 0), row(future, 1)])
        .unwrap();
    engine.shutdown().unwrap();
    c.trades.retention.enabled = true;
    c.trades.retention.duration = "1s".to_owned().try_into().unwrap();
    let engine = open(c.clone());
    let page = engine.scan_trades(id, query(old, future + 1)).unwrap();
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.rows[0].exchange_ts, Some(future));
    assert!(matches!(
        engine.append_trades(id, &[row(future, 2), row(old, 3)]),
        Err(StorageError::OutsideRetention)
    ));
    assert_eq!(engine.stats().unwrap().buffered_rows, 0);
    drop(page);
    engine.shutdown().unwrap();
    let engine = open(c);
    assert_eq!(engine.list_segments(id, 0, 100).unwrap().items.len(), 1);
    engine.shutdown().unwrap();
}

#[test]
fn shutdown_drains_bounded_maintenance_and_reopens_every_accepted_row() {
    let root = tempfile::tempdir().unwrap();
    let mut c = config(root.path());
    c.trades.segment.max_rows = 32;
    let engine = open(c.clone());
    let id = metadata().uuid;
    engine.register_instrument(metadata()).unwrap();
    let rows = (0..64).map(|i| row((i % 5) as i64, i)).collect::<Vec<_>>();
    engine.append_trades(id, &rows).unwrap();
    engine.seal(id).unwrap();
    engine.shutdown().unwrap();
    let engine = open(c);
    assert_eq!(engine.scan_trades(id, query(0, 5)).unwrap().rows.len(), 64);
    engine.shutdown().unwrap();
}
