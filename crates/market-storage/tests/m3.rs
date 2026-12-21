use market_storage::{
    EngineConfig, StorageConfig, StorageEngine, StorageError, TradesConfig,
    column::RawColumnReader, segment::SegmentMetadata,
};
use market_types::{FixedPoint, InstrumentMetadata, Scale, Timestamp, Trade, TradeSide};
use std::{
    fs,
    io::Write,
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
fn row(timestamp: i64) -> Trade {
    Trade::new(
        Timestamp(timestamp),
        Timestamp(-1),
        FixedPoint(i64::MIN),
        FixedPoint(1),
        TradeSide::Unknown,
        format!("source-{timestamp}-ą"),
        256,
    )
    .unwrap()
}
fn generation(root: &Path) -> PathBuf {
    let segment = root.join(format!(
        "datasets/trades/layout_v1/{}/1970-01-01T00-00-00Z/000001",
        instrument().uuid
    ));
    segment.join(fs::read_to_string(segment.join("CURRENT")).unwrap().trim())
}
fn crash(root: &Path) {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "abrupt_process_exit_helper", "--nocapture"])
        .env("MDSE_M3_CRASH_ROOT", root)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn create(root: &Path) {
    let engine = StorageEngine::open(config(root)).unwrap();
    engine.register_instrument(instrument()).unwrap();
    engine
        .append_trades(instrument().uuid, &[row(2), row(1), row(1)])
        .unwrap();
    engine.shutdown().unwrap();
}

#[test]
fn startup_truncates_only_uncommitted_tails_and_discards_stale_temporary_metadata() {
    let root = tempfile::tempdir().unwrap();
    crash(root.path());
    let directory = generation(root.path());
    let metadata = SegmentMetadata::read(&directory).unwrap();
    let mut original = Vec::new();
    for entry in fs::read_dir(&directory).unwrap() {
        let path = entry.unwrap().path();
        if path.file_name().unwrap() == "segment.meta" {
            continue;
        }
        original.push((path.clone(), fs::read(&path).unwrap()));
        fs::OpenOptions::new()
            .append(true)
            .open(path)
            .unwrap()
            .write_all(b"incomplete tail")
            .unwrap();
    }
    fs::write(directory.join("segment.meta.tmp"), "broken candidate").unwrap();
    let mut prefix = RawColumnReader::open_committed(&directory, &metadata, 256).unwrap();
    for expected in [row(0), row(1), row(2)] {
        assert_eq!(prefix.next_trade().unwrap(), Some(expected));
    }
    assert!(prefix.next_trade().unwrap().is_none());
    drop(prefix);
    let engine = StorageEngine::open(config(root.path())).unwrap();
    engine.shutdown().unwrap();
    for (path, bytes) in original {
        assert_eq!(fs::read(path).unwrap(), bytes);
    }
    assert!(!directory.join("segment.meta.tmp").exists());
    assert_eq!(SegmentMetadata::read(&directory).unwrap(), metadata);
}
#[test]
fn corruption_of_a_committed_value_fails_startup_and_preserves_evidence() {
    let root = tempfile::tempdir().unwrap();
    create(root.path());
    let directory = generation(root.path());
    let path = directory.join("price.col");
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] ^= 1;
    bytes.extend_from_slice(b"evidence");
    fs::write(&path, &bytes).unwrap();
    assert!(matches!(
        StorageEngine::open(config(root.path())),
        Err(StorageError::Corrupt(_))
    ));
    assert_eq!(fs::read(path).unwrap(), bytes);
    assert_eq!(SegmentMetadata::read(&directory).unwrap().committed_rows, 3);
}
#[test]
fn current_is_authoritative_even_when_a_higher_unpublished_generation_exists() {
    let root = tempfile::tempdir().unwrap();
    create(root.path());
    let directory = generation(root.path());
    let segment = directory.parent().unwrap();
    fs::create_dir(segment.join("gen_999999")).unwrap();
    let engine = StorageEngine::open(config(root.path())).unwrap();
    engine.shutdown().unwrap();
    fs::write(segment.join("CURRENT"), "../gen_999999\n").unwrap();
    assert!(StorageEngine::open(config(root.path())).is_err());
    assert_eq!(
        fs::read_to_string(segment.join("CURRENT")).unwrap(),
        "../gen_999999\n"
    );
}
#[test]
fn concurrent_submitters_share_one_owner_and_all_accepted_rows_survive_flush() {
    let root = tempfile::tempdir().unwrap();
    let engine = StorageEngine::open(config(root.path())).unwrap();
    engine.register_instrument(instrument()).unwrap();
    std::thread::scope(|scope| {
        for writer in 0..4 {
            let engine = &engine;
            scope.spawn(move || {
                for index in 0..20 {
                    assert_eq!(
                        engine
                            .append_trades(instrument().uuid, &[row(writer * 20 + index)])
                            .unwrap(),
                        1
                    );
                }
            });
        }
    });
    engine.flush().unwrap();
    assert_eq!(engine.stats().unwrap().buffered_rows, 0);
    engine.shutdown().unwrap();
    let directory = generation(root.path());
    let metadata = SegmentMetadata::read(&directory).unwrap();
    assert_eq!(metadata.committed_rows, 80);
    let mut reader = RawColumnReader::open_committed(&directory, &metadata, 256).unwrap();
    let mut timestamps = Vec::new();
    while let Some(row) = reader.next_trade().unwrap() {
        timestamps.push(row.exchange_ts().0);
    }
    timestamps.sort();
    assert_eq!(timestamps, (0..80).collect::<Vec<_>>());
    let restarted = StorageEngine::open(config(root.path())).unwrap();
    restarted.shutdown().unwrap();
}
#[test]
fn abrupt_process_exit_helper() {
    let Some(path) = std::env::var_os("MDSE_M3_CRASH_ROOT") else {
        return;
    };
    let root = PathBuf::from(path);
    let engine = StorageEngine::open(config(&root)).unwrap();
    engine.register_instrument(instrument()).unwrap();
    engine
        .append_trades(instrument().uuid, &[row(0), row(1), row(2)])
        .unwrap();
    engine.flush().unwrap();
    engine.append_trades(instrument().uuid, &[row(3)]).unwrap();
    std::process::exit(0);
}
#[test]
fn process_exit_loses_ram_tail_but_does_not_duplicate_the_committed_prefix() {
    let root = tempfile::tempdir().unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "abrupt_process_exit_helper", "--nocapture"])
        .env("MDSE_M3_CRASH_ROOT", root.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let engine = StorageEngine::open(config(root.path())).unwrap();
    let directory = generation(root.path());
    assert_eq!(SegmentMetadata::read(&directory).unwrap().committed_rows, 3);
    engine.append_trades(instrument().uuid, &[row(3)]).unwrap();
    engine.shutdown().unwrap();
    let directory = generation(root.path());
    let metadata = SegmentMetadata::read(&directory).unwrap();
    assert_eq!(metadata.committed_rows, 4);
    let mut reader = RawColumnReader::open_committed(&directory, &metadata, 256).unwrap();
    for expected in 0..4 {
        assert_eq!(reader.next_trade().unwrap(), Some(row(expected)));
    }
    assert!(reader.next_trade().unwrap().is_none());
}

#[test]
fn flush_failure_is_visible_and_failed_shutdown_releases_ownership_without_retry() {
    let root = tempfile::tempdir().unwrap();
    crash(root.path());
    let engine = StorageEngine::open(config(root.path())).unwrap();
    let directory = generation(root.path());
    fs::write(
        directory.join("segment.meta.tmp"),
        "occupied staging metadata",
    )
    .unwrap();
    engine.append_trades(instrument().uuid, &[row(3)]).unwrap();
    assert!(engine.flush().is_err());
    assert!(engine.stats().unwrap().failure.is_some());
    assert!(matches!(
        engine.append_trades(instrument().uuid, &[row(4)]),
        Err(StorageError::Unavailable)
    ));
    assert!(engine.shutdown().is_err());
    let reopened = StorageEngine::open(config(root.path())).unwrap();
    assert_eq!(SegmentMetadata::read(&directory).unwrap().committed_rows, 3);
    reopened.shutdown().unwrap();
}
#[test]
fn m2_staging_data_is_preserved_and_never_promoted_by_recovery() {
    let root = tempfile::tempdir().unwrap();
    let mut registry = market_storage::Registry::open(root.path(), 86_400_000_000_000).unwrap();
    registry.register_instrument(instrument()).unwrap();
    let partition = registry.partition_resolver().resolve(Timestamp(0)).unwrap();
    let one = std::num::NonZeroU64::new(1).unwrap();
    let staging = registry
        .create_staging_generation(instrument().uuid, &partition, one, one)
        .unwrap();
    let mut buffer = market_storage::buffer::ColumnBuffer::new(1, 1024, 256).unwrap();
    buffer.push(&row(99)).unwrap();
    market_storage::column::write_raw_columns(&staging, &buffer).unwrap();
    SegmentMetadata::empty(one, 0, 2)
        .unwrap()
        .write_new(&staging)
        .unwrap();
    drop(registry);
    let original = fs::read(staging.join("trade_id.col")).unwrap();
    let engine = StorageEngine::open(config(root.path())).unwrap();
    engine.append_trades(instrument().uuid, &[row(0)]).unwrap();
    engine.shutdown().unwrap();
    assert_eq!(fs::read(staging.join("trade_id.col")).unwrap(), original);
    assert!(!staging.parent().unwrap().join("CURRENT").exists());
    let path = staging
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("000002/gen_000002");
    assert_eq!(SegmentMetadata::read(&path).unwrap().committed_rows, 1);
}
