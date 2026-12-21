use market_storage::{
    EngineConfig, StorageConfig, StorageEngine, StorageError, TradesConfig,
    query::{Column, Cursor, ProjectedTrade, Projection, Query},
};
use market_types::{FixedPoint, InstrumentMetadata, Scale, Timestamp, Trade, TradeSide};
use std::{
    fs,
    path::{Path, PathBuf},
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
    let mut config = EngineConfig {
        storage: source.storage,
        trades: source.datasets.trades,
        max_batch_rows: 1000,
        queue_capacity: 8,
    };
    config.trades.retention.enabled = false;
    config.trades.compression.enabled = false;
    config.storage.data_dir = root.to_str().unwrap().into();
    config.storage.memory_budget_mb = 12;
    config.storage.maintenance_memory_reserve_mb = 4;
    config.storage.max_active_buffers = 2;
    config.trades.buffer.max_rows = 100;
    config.trades.buffer.max_size_mb = 1;
    config.trades.segment.block_rows = 2;
    config.trades.buffer.flush_interval = "1h".to_owned().try_into().unwrap();
    config
}
fn instrument() -> InstrumentMetadata {
    InstrumentMetadata {
        uuid: "019b2a1c-7f10-7000-8000-123456789abc".parse().unwrap(),
        price_scale: Scale::new(8).unwrap(),
        quantity_scale: Scale::new(6).unwrap(),
    }
}
fn row(ts: i64, id: &str) -> Trade {
    Trade::new(
        Timestamp(ts),
        Timestamp(ts.saturating_add(1)),
        FixedPoint(-12),
        FixedPoint(1),
        TradeSide::Sell,
        id.into(),
        256,
    )
    .unwrap()
}
fn query() -> Query {
    Query {
        from: -10,
        to: 10,
        columns: Projection::ALL,
        limit: 100,
        max_bytes: 1_048_576,
        cursor: None,
    }
}
fn engine(root: &Path) -> StorageEngine {
    let engine = StorageEngine::open(config(root)).unwrap();
    engine.register_instrument(instrument()).unwrap();
    engine
}
fn selected(root: &Path, sequence: u64) -> PathBuf {
    let segment = root.join(format!(
        "datasets/trades/layout_v1/{}/1970-01-01T00-00-00Z/{sequence:06}",
        instrument().uuid
    ));
    segment.join(fs::read_to_string(segment.join("CURRENT")).unwrap().trim())
}
fn all(engine: &StorageEngine, mut request: Query) -> Vec<ProjectedTrade> {
    let mut result = Vec::new();
    loop {
        let page = engine
            .scan_trades(instrument().uuid, request.clone())
            .unwrap();
        result.extend(page.rows.iter().cloned());
        request.cursor = page.next_cursor.clone();
        if request.cursor.is_none() {
            break;
        }
    }
    result
}

#[test]
fn a_snapshot_spans_ram_and_disk_without_duplication_through_flush_and_sealing() {
    let root = tempfile::tempdir().unwrap();
    let engine = engine(root.path());
    let id = instrument().uuid;
    engine.append_trades(id, &[row(2, "disk")]).unwrap();
    engine.flush().unwrap();
    engine.append_trades(id, &[row(1, "ram")]).unwrap();
    let snapshot = engine.snapshot_trades(id, -10, 10).unwrap();
    engine.flush().unwrap();
    engine.append_trades(id, &[row(0, "later")]).unwrap();
    engine.seal(id).unwrap();
    assert!(
        root.path()
            .join(format!(
                "datasets/trades/layout_v1/{id}/1970-01-01T00-00-00Z/000001/gen_000001"
            ))
            .exists()
    );
    let old = snapshot.scan(query()).unwrap();
    assert_eq!(
        old.rows
            .iter()
            .map(|r| r.trade_id.as_deref().unwrap())
            .collect::<Vec<_>>(),
        ["ram", "disk"]
    );
    let new = engine.scan_trades(id, query()).unwrap();
    assert_eq!(new.rows.len(), 3);
    assert!(new.diagnostics.mapped_opens > 0);
    assert_eq!(new.rows[0].trade_id.as_deref(), Some("later"));
    drop(snapshot);
    drop(old);
    drop(new);
    engine.flush().unwrap();
    assert_eq!(engine.stats().unwrap().retired_generations, 0);
    engine.shutdown().unwrap();
}
#[test]
fn equal_timestamps_overlapping_segments_and_opaque_pagination_are_deterministic() {
    let root = tempfile::tempdir().unwrap();
    let mut cfg = config(root.path());
    cfg.trades.segment.max_rows = 2;
    let engine = StorageEngine::open(cfg).unwrap();
    let id = instrument().uuid;
    engine.register_instrument(instrument()).unwrap();
    engine
        .append_trades(
            id,
            &[
                row(3, "a"),
                row(1, "b"),
                row(2, "c"),
                row(1, "d"),
                row(0, "e"),
                row(1, "f"),
            ],
        )
        .unwrap();
    let mut request = query();
    request.limit = 2;
    let rows = all(&engine, request.clone());
    assert_eq!(
        rows.iter()
            .map(|r| r.trade_id.as_deref().unwrap())
            .collect::<Vec<_>>(),
        ["e", "b", "d", "f", "c", "a"]
    );
    let first = engine.scan_trades(id, request.clone()).unwrap();
    let cursor = first.next_cursor.clone().unwrap();
    request.cursor = Some(cursor.clone());
    request.columns = Projection::new(&[Column::Price]).unwrap();
    assert!(matches!(
        engine.scan_trades(id, request.clone()),
        Err(StorageError::InvalidCursor)
    ));
    request.columns = Projection::ALL;
    engine.append_trades(id, &[row(4, "new")]).unwrap();
    assert!(matches!(
        engine.scan_trades(id, request),
        Err(StorageError::CursorStale)
    ));
    assert!(cursor.as_str().parse::<Cursor>().is_ok());
    engine.shutdown().unwrap();
}
#[test]
fn time_pruning_projection_and_corruption_checks_use_external_indexes() {
    let root = tempfile::tempdir().unwrap();
    let engine = engine(root.path());
    let id = instrument().uuid;
    engine
        .append_trades(id, &[row(0, "a"), row(1, "b"), row(5, "c"), row(6, "d")])
        .unwrap();
    engine.seal(id).unwrap();
    let mut request = query();
    request.from = 0;
    request.to = 2;
    request.columns = Projection::new(&[Column::ExchangeTs, Column::Price]).unwrap();
    let page = engine.scan_trades(id, request.clone()).unwrap();
    assert_eq!(page.rows.len(), 2);
    assert_eq!(page.diagnostics.blocks_read, 1);
    assert_eq!(page.diagnostics.blocks_pruned, 1);
    assert!(
        page.rows
            .iter()
            .all(|r| r.trade_id.is_none() && r.quantity.is_none())
    );
    drop(page);
    let path = selected(root.path(), 1);
    let quantity = path.join("quantity.col");
    let mut bytes = fs::read(&quantity).unwrap();
    bytes[0] ^= 1;
    fs::write(&quantity, &bytes).unwrap();
    assert_eq!(
        engine.scan_trades(id, request.clone()).unwrap().rows.len(),
        2
    );
    request.columns = Projection::ALL;
    assert!(matches!(
        engine.scan_trades(id, request.clone()),
        Err(StorageError::Corrupt(_))
    ));
    let time = path.join("time.idx");
    let mut bytes = fs::read(&time).unwrap();
    bytes[0] ^= 1;
    fs::write(time, bytes).unwrap();
    assert!(matches!(
        engine.scan_trades(id, request),
        Err(StorageError::Corrupt(_))
    ));
    engine.shutdown().unwrap();
}
#[test]
fn byte_rows_memory_and_descriptor_budgets_are_enforced() {
    let root = tempfile::tempdir().unwrap();
    let mut cfg = config(root.path());
    cfg.storage.max_open_files = 17;
    let engine = StorageEngine::open(cfg).unwrap();
    let id = instrument().uuid;
    engine.register_instrument(instrument()).unwrap();
    engine
        .append_trades(id, &[row(0, "a"), row(1, "b"), row(2, "c")])
        .unwrap();
    let mut request = query();
    request.columns = Projection::new(&[Column::ExchangeTs]).unwrap();
    request.max_bytes = 1536;
    let page = engine.scan_trades(id, request.clone()).unwrap();
    assert_eq!(page.rows.len(), 2);
    assert!(page.next_cursor.is_some());
    drop(page);
    request.limit = usize::MAX;
    assert!(engine.scan_trades(id, request.clone()).is_err());
    request.limit = 100;
    request.max_bytes = 1024;
    assert!(engine.scan_trades(id, request.clone()).is_err());
    engine.flush().unwrap();
    request.max_bytes = 1_048_576;
    assert!(matches!(
        engine.scan_trades(id, request),
        Err(StorageError::Limit(_))
    ));
    engine.shutdown().unwrap();
}
#[test]
fn old_readers_pin_files_and_directory_ownership_until_finished() {
    let root = tempfile::tempdir().unwrap();
    let cfg = config(root.path());
    let engine = StorageEngine::open(cfg.clone()).unwrap();
    let id = instrument().uuid;
    engine.register_instrument(instrument()).unwrap();
    engine.append_trades(id, &[row(1, "old")]).unwrap();
    engine.flush().unwrap();
    let old = engine.snapshot_trades(id, -10, 10).unwrap();
    engine.append_trades(id, &[row(0, "new")]).unwrap();
    engine.shutdown().unwrap();
    assert!(matches!(
        StorageEngine::open(cfg.clone()),
        Err(StorageError::Locked)
    ));
    assert_eq!(old.scan(query()).unwrap().rows.len(), 1);
    drop(old);
    let restarted = StorageEngine::open(cfg).unwrap();
    let page = restarted.scan_trades(id, query()).unwrap();
    assert_eq!(page.rows.len(), 2);
    assert!(page.diagnostics.mapped_opens > 0);
    drop(page);
    assert!(
        !selected(root.path(), 1)
            .parent()
            .unwrap()
            .join("gen_000001")
            .exists()
    );
    restarted.shutdown().unwrap();
}
#[test]
fn catalog_inspection_uses_memory_and_restart_reconstructs_it() {
    let root = tempfile::tempdir().unwrap();
    let cfg = config(root.path());
    let engine = StorageEngine::open(cfg.clone()).unwrap();
    let id = instrument().uuid;
    engine.register_instrument(instrument()).unwrap();
    engine
        .append_trades(id, &[row(0, "a"), row(1, "b")])
        .unwrap();
    engine.seal(id).unwrap();
    let path = selected(root.path(), 1).join("segment.meta");
    let original = fs::read(&path).unwrap();
    fs::write(&path, "broken on disk").unwrap();
    let catalog = engine.list_segments(id, 0, 1).unwrap();
    assert_eq!(catalog.items[0].metadata.committed_rows, 2);
    assert_eq!(catalog.items[0].metadata.state, "sealed");
    assert_eq!(catalog.next_offset, None);
    drop(catalog);
    fs::write(path, original).unwrap();
    engine.shutdown().unwrap();
    let engine = StorageEngine::open(cfg).unwrap();
    assert_eq!(engine.list_segments(id, 0, 1).unwrap().items.len(), 1);
    engine.shutdown().unwrap();
}
#[test]
fn positional_mode_matches_mmap_and_half_open_ranges_include_late_records() {
    let root = tempfile::tempdir().unwrap();
    let mut cfg = config(root.path());
    cfg.storage.read_mode = "buffered".into();
    let engine = StorageEngine::open(cfg).unwrap();
    let id = instrument().uuid;
    engine.register_instrument(instrument()).unwrap();
    engine
        .append_trades(
            id,
            &[
                row(2, "a"),
                row(-1, "negative"),
                row(0, "late"),
                row(1, "b"),
            ],
        )
        .unwrap();
    engine.seal(id).unwrap();
    let mut request = query();
    request.from = 0;
    request.to = 2;
    let page = engine.scan_trades(id, request).unwrap();
    assert_eq!(
        page.rows
            .iter()
            .map(|r| r.exchange_ts.unwrap())
            .collect::<Vec<_>>(),
        [0, 1]
    );
    assert_eq!(page.diagnostics.mapped_opens, 0);
    engine.shutdown().unwrap();
}

use proptest::prelude::*;
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn indexed_queries_equal_stable_reference_across_ram_flush_sealing_and_restart(timestamps in prop::collection::vec(-3i64..4,0..24),from in -4i64..2,to in 2i64..5) {
        let root=tempfile::tempdir().unwrap();let mut cfg=config(root.path());cfg.trades.segment.max_rows=5;cfg.trades.buffer.max_rows=4;let engine=StorageEngine::open(cfg.clone()).unwrap();let id=instrument().uuid;engine.register_instrument(instrument()).unwrap();
        let input:Vec<_>=timestamps.iter().enumerate().map(|(i,ts)|row(*ts,&format!("source-{i}"))).collect();engine.append_trades(id,&input).unwrap();
        let mut reference:Vec<_>=input.iter().filter(|r|from<=r.exchange_ts().0 && r.exchange_ts().0<to).cloned().collect();reference.sort_by_key(|r|r.exchange_ts());
        let mut request=query();request.from=from;request.to=to;request.limit=3;
        let expected:Vec<_>=reference.iter().map(|r|r.trade_id().to_owned()).collect();
        let values=|rows:Vec<ProjectedTrade>|rows.into_iter().map(|r|r.trade_id.unwrap()).collect::<Vec<_>>();
        prop_assert_eq!(values(all(&engine,request.clone())),expected.clone());engine.flush().unwrap();prop_assert_eq!(values(all(&engine,request.clone())),expected.clone());
        engine.seal(id).unwrap();prop_assert_eq!(values(all(&engine,request.clone())),expected.clone());engine.shutdown().unwrap();
        let restarted=StorageEngine::open(cfg).unwrap();prop_assert_eq!(values(all(&restarted,request)),expected);restarted.shutdown().unwrap();
    }
}

#[test]
fn a_reader_finishes_while_the_owner_flushes_sorts_and_publishes() {
    let root = tempfile::tempdir().unwrap();
    let engine = engine(root.path());
    let id = instrument().uuid;
    let input: Vec<_> = (0..64).map(|i| row(i % 7, &format!("r-{i}"))).collect();
    engine.append_trades(id, &input[..32]).unwrap();
    engine.flush().unwrap();
    engine.append_trades(id, &input[32..]).unwrap();
    let snapshot = engine.snapshot_trades(id, -10, 10).unwrap();
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            barrier.wait();
            for _ in 0..8 {
                let page = snapshot.scan(query()).unwrap();
                assert_eq!(page.rows.len(), 64);
                let mut ids = page
                    .rows
                    .iter()
                    .map(|r| r.trade_id.as_ref().unwrap().clone())
                    .collect::<Vec<_>>();
                ids.sort();
                ids.dedup();
                assert_eq!(ids.len(), 64);
            }
        });
        barrier.wait();
        engine.seal(id).unwrap();
    });
    assert_eq!(
        snapshot.scan(query()).unwrap().rows,
        engine.scan_trades(id, query()).unwrap().rows
    );
    drop(snapshot);
    engine.shutdown().unwrap();
}
#[test]
fn snapshots_captured_during_appends_always_contain_a_complete_input_prefix() {
    let root = tempfile::tempdir().unwrap();
    let engine = engine(root.path());
    let id = instrument().uuid;
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for index in 0..40 {
                engine
                    .append_trades(id, &[row(0, &format!("r-{index}"))])
                    .unwrap();
            }
        });
        for _ in 0..12 {
            let page = engine.scan_trades(id, query()).unwrap();
            for (index, row) in page.rows.iter().enumerate() {
                assert_eq!(row.trade_id.as_deref(), Some(format!("r-{index}").as_str()));
            }
        }
    });
    engine.shutdown().unwrap();
}
