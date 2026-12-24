use market_storage::{
    Registration, Registry, StorageError,
    buffer::ColumnBuffer,
    column::{COLUMN_FILES, RawColumnReader, write_raw_columns},
    partition::PartitionResolver,
    segment::SegmentMetadata,
};
use market_types::{
    FixedPoint, InstrumentId, InstrumentMetadata, Scale, Timestamp, Trade, TradeSide,
};
use std::{
    fs,
    num::NonZeroU64,
    path::{Path, PathBuf},
};
use tempfile::TempDir;

const DAY: i64 = 86_400_000_000_000;
fn instrument() -> InstrumentMetadata {
    InstrumentMetadata {
        uuid: "019b2a1c-7f10-7000-8000-123456789abc".parse().unwrap(),
        price_scale: Scale::new(8).unwrap(),
        quantity_scale: Scale::new(6).unwrap(),
    }
}
fn trade(ts: i64, receive: i64, price: i64, quantity: i64, side: TradeSide, id: &str) -> Trade {
    Trade::new(
        Timestamp(ts),
        Timestamp(receive),
        FixedPoint(price),
        FixedPoint(quantity),
        side,
        id.into(),
        256,
    )
    .unwrap()
}
fn samples() -> Vec<Trade> {
    vec![
        trade(
            i64::MAX,
            i64::MIN,
            i64::MIN,
            i64::MAX,
            TradeSide::Buy,
            "source-001",
        ),
        trade(-1, 0, -10, 1, TradeSide::Sell, "ą🦀"),
        trade(-1, i64::MAX, i64::MAX, 42, TradeSide::Unknown, "000001"),
    ]
}
fn buffer(trades: &[Trade]) -> ColumnBuffer {
    let mut buffer = ColumnBuffer::new(16, 8192, 256).unwrap();
    for trade in trades {
        buffer.push(trade).unwrap();
    }
    buffer
}
fn fixture() -> (TempDir, PathBuf) {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("gen_000001.tmp");
    fs::create_dir(&path).unwrap();
    write_raw_columns(&path, &buffer(&samples())).unwrap();
    (temp, path)
}
fn write_offsets(path: &Path, values: &[u64]) {
    fs::write(
        path.join("trade_id.offsets"),
        values
            .iter()
            .flat_map(|n| n.to_le_bytes())
            .collect::<Vec<_>>(),
    )
    .unwrap();
}

#[test]
fn registry_persists_restores_and_protects_scales() {
    let root = TempDir::new().unwrap();
    let metadata = instrument();
    let mut registry = Registry::open(root.path(), DAY).unwrap();
    assert!(matches!(
        registry.instrument_metadata(metadata.uuid),
        Err(StorageError::UnknownInstrument(_))
    ));
    assert_eq!(
        registry.register_instrument(metadata).unwrap(),
        Registration::Created
    );
    let path = registry
        .layout_path()
        .join(metadata.uuid.to_string())
        .join("metadata.toml");
    let original = fs::read(&path).unwrap();
    assert_eq!(
        registry.register_instrument(metadata).unwrap(),
        Registration::Existing
    );
    assert_eq!(fs::read(&path).unwrap(), original);
    for changed in [
        InstrumentMetadata {
            price_scale: Scale::new(9).unwrap(),
            ..metadata
        },
        InstrumentMetadata {
            quantity_scale: Scale::new(9).unwrap(),
            ..metadata
        },
    ] {
        assert!(matches!(
            registry.register_instrument(changed),
            Err(StorageError::MetadataConflict(_))
        ));
        assert_eq!(fs::read(&path).unwrap(), original);
    }
    let second = InstrumentMetadata {
        uuid: "019b2a1c-7f10-7000-8000-123456789abd".parse().unwrap(),
        ..metadata
    };
    registry.register_instrument(second).unwrap();
    drop(registry);
    let restored = Registry::open(root.path(), DAY).unwrap();
    assert_eq!(
        restored.instrument_metadata(metadata.uuid).unwrap(),
        metadata
    );
    assert_eq!(restored.instrument_metadata(second.uuid).unwrap(), second);
    let text = String::from_utf8(original).unwrap();
    assert_eq!(toml::from_str::<toml::Table>(&text).unwrap().len(), 4);
    assert!(text.contains("metadata_version = 2"));
}

#[test]
fn root_lock_excludes_a_second_owner_and_releases_on_drop() {
    let root = TempDir::new().unwrap();
    let first = Registry::open(root.path(), DAY).unwrap();
    assert!(matches!(
        Registry::open(root.path(), DAY),
        Err(StorageError::Locked)
    ));
    drop(first);
    assert!(Registry::open(root.path(), DAY).is_ok());
}

#[test]
fn persisted_layout_is_never_reinterpreted() {
    let root = TempDir::new().unwrap();
    let first = Registry::open(root.path(), DAY).unwrap();
    let layout = first.layout_path().to_path_buf();
    let original = fs::read(layout.join("layout.toml")).unwrap();
    drop(first);
    assert!(matches!(
        Registry::open(root.path(), DAY / 24),
        Err(StorageError::LayoutMismatch)
    ));
    assert_eq!(fs::read(layout.join("layout.toml")).unwrap(), original);
    for source in [
        "layout_version = 2",
        "partition_anchor_ns = 1",
        "timezone = \"CET\"",
    ] {
        let text = String::from_utf8(original.clone()).unwrap();
        let line = text
            .lines()
            .find(|line| line.starts_with(source.split(" =").next().unwrap()))
            .unwrap();
        fs::write(layout.join("layout.toml"), text.replace(line, source)).unwrap();
        assert!(matches!(
            Registry::open(root.path(), DAY),
            Err(StorageError::LayoutMismatch)
        ));
    }
    fs::remove_file(layout.join("layout.toml")).unwrap();
    fs::create_dir(layout.join(instrument().uuid.to_string())).unwrap();
    assert!(Registry::open(root.path(), DAY).is_err());
}

#[test]
fn corrupted_instrument_metadata_is_reported_not_skipped() {
    for replacement in [
        "uuid = 'invalid'",
        "metadata_version = 3",
        "price_scale = 19",
        "quantity_scale = 255",
        "uuid = '019b2a1c-7f10-7000-8000-123456789abd'",
    ] {
        let root = TempDir::new().unwrap();
        let mut registry = Registry::open(root.path(), DAY).unwrap();
        registry.register_instrument(instrument()).unwrap();
        let path = registry
            .layout_path()
            .join(instrument().uuid.to_string())
            .join("metadata.toml");
        let source = fs::read_to_string(&path).unwrap();
        let key = replacement.split(" =").next().unwrap();
        let line = source.lines().find(|line| line.starts_with(key)).unwrap();
        fs::write(path, source.replace(line, replacement)).unwrap();
        assert!(registry.instrument_metadata(instrument().uuid).is_err());
        drop(registry);
        assert!(Registry::open(root.path(), DAY).is_err(), "{replacement}");
    }
}

#[test]
fn malformed_paths_and_oversized_metadata_are_rejected() {
    let root = TempDir::new().unwrap();
    let mut registry = Registry::open(root.path(), DAY).unwrap();
    registry.register_instrument(instrument()).unwrap();
    let layout = registry.layout_path().to_path_buf();
    let path = layout
        .join(instrument().uuid.to_string())
        .join("metadata.toml");
    fs::write(&path, vec![b'x'; 65_537]).unwrap();
    assert!(matches!(
        registry.instrument_metadata(instrument().uuid),
        Err(StorageError::Limit(_))
    ));
    drop(registry);
    fs::remove_dir_all(layout.join(instrument().uuid.to_string())).unwrap();
    fs::create_dir(layout.join("INVALID-INSTRUMENT")).unwrap();
    assert!(Registry::open(root.path(), DAY).is_err());
}

#[test]
fn unpublished_registration_is_not_restored_or_overwritten() {
    let root = TempDir::new().unwrap();
    let registry = Registry::open(root.path(), DAY).unwrap();
    let pending = registry
        .layout_path()
        .join(format!("{}.tmp", instrument().uuid));
    fs::create_dir(&pending).unwrap();
    fs::write(pending.join("metadata.toml"), "interrupted write").unwrap();
    drop(registry);
    let mut registry = Registry::open(root.path(), DAY).unwrap();
    assert!(matches!(
        registry.instrument_metadata(instrument().uuid),
        Err(StorageError::UnknownInstrument(_))
    ));
    assert!(registry.register_instrument(instrument()).is_err());
    assert_eq!(
        fs::read_to_string(pending.join("metadata.toml")).unwrap(),
        "interrupted write"
    );
}

#[test]
fn partition_boundaries_names_negative_time_and_overflow() {
    let daily = PartitionResolver::new(DAY).unwrap();
    for (timestamp, name, start) in [
        (0, "1970-01-01T00-00-00Z", 0),
        (DAY - 1, "1970-01-01T00-00-00Z", 0),
        (DAY, "1970-01-02T00-00-00Z", DAY),
        (-1, "1969-12-31T00-00-00Z", -DAY),
        (-DAY, "1969-12-31T00-00-00Z", -DAY),
    ] {
        let partition = daily.resolve(Timestamp(timestamp)).unwrap();
        assert_eq!(partition.name(), name);
        assert_eq!(partition.start(), Timestamp(start));
        assert_eq!(partition.end(), Timestamp(start + DAY));
        assert_eq!(daily.parse(name).unwrap(), partition);
    }
    let hourly = PartitionResolver::new(DAY / 24).unwrap();
    assert_eq!(
        hourly.resolve(Timestamp(DAY / 24)).unwrap().name(),
        "1970-01-01T01-00-00Z"
    );
    assert_eq!(
        daily
            .resolve(Timestamp(1_797_465_600_000_000_000))
            .unwrap()
            .name(),
        "2026-12-17T00-00-00Z"
    );
    for invalid in [0, -1, 1, i64::MAX] {
        assert!(PartitionResolver::new(invalid).is_err());
    }
    for timestamp in [i64::MIN, i64::MAX] {
        assert!(daily.resolve(Timestamp(timestamp)).is_err());
    }
    for invalid in [
        "../1970-01-01",
        "1970-01-01T01-00-00Z",
        "1970-01-01T00:00:00Z",
        "1970-01-01T00-00-00+01",
        "1970-02-30T00-00-00Z",
        "1970-01-01T00-00-60Z",
    ] {
        assert!(daily.parse(invalid).is_err(), "{invalid}");
    }
}

#[test]
fn bounded_buffer_rejections_preserve_alignment_and_contents() {
    let trades = samples();
    let mut buffer = ColumnBuffer::new(2, 4096, 256).unwrap();
    let capacity = buffer.allocated_bytes().unwrap();
    for trade in &trades[..2] {
        buffer.push(trade).unwrap();
    }
    assert!(buffer.push(&trades[2]).is_err());
    assert_eq!(buffer.len(), 2);
    assert_eq!(buffer.allocated_bytes().unwrap(), capacity);
    assert!(capacity <= 4096);
    for (i, trade) in trades[..2].iter().enumerate() {
        assert_eq!(buffer.trade(i).unwrap(), *trade);
    }
    assert!(buffer.trade(2).is_err());
    let mut bytes_limited = ColumnBuffer::new(2, 100, 10).unwrap();
    bytes_limited.push(&trades[0]).unwrap();
    assert!(
        bytes_limited
            .push(&trade(0, 0, 0, 1, TradeSide::Buy, "x"))
            .is_err()
    );
    assert_eq!(bytes_limited.len(), 1);
    assert_eq!(bytes_limited.trade(0).unwrap(), trades[0]);
    let mut maximum_id = ColumnBuffer::new(1000, 1024, 256).unwrap();
    maximum_id
        .push(&trade(0, 0, 0, 1, TradeSide::Buy, &"x".repeat(256)))
        .unwrap();
    assert_eq!(maximum_id.len(), 1);
    assert!(ColumnBuffer::new(1, 50, 256).is_err());
    let mut id_limited = ColumnBuffer::new(1, 1024, 1).unwrap();
    assert!(
        id_limited
            .push(&trade(0, 0, 0, 1, TradeSide::Buy, "ą"))
            .is_err()
    );
    assert!(id_limited.is_empty());
    assert!(ColumnBuffer::new(0, 1024, 256).is_err());
    assert!(ColumnBuffer::new(1, 49, 256).is_err());
    assert!(ColumnBuffer::new(1, 1024, 0).is_err());
}

#[test]
fn canonical_staging_layout_and_exact_raw_payloads() {
    let root = TempDir::new().unwrap();
    let mut registry = Registry::open(root.path(), DAY).unwrap();
    registry.register_instrument(instrument()).unwrap();
    let partition = registry.partition_resolver().resolve(Timestamp(0)).unwrap();
    let one = NonZeroU64::new(1).unwrap();
    let generation = registry
        .create_staging_generation(instrument().uuid, &partition, one, one)
        .unwrap();
    assert_eq!(
        generation.strip_prefix(root.path()).unwrap(),
        Path::new(
            "datasets/trades/layout_v1/019b2a1c-7f10-7000-8000-123456789abc/1970-01-01T00-00-00Z/000001/gen_000001.tmp"
        )
    );
    let trades = samples();
    write_raw_columns(&generation, &buffer(&trades)).unwrap();
    let metadata = SegmentMetadata::empty(one, -1, 8192).unwrap();
    metadata.write_new(&generation).unwrap();
    assert_eq!(SegmentMetadata::read(&generation).unwrap(), metadata);
    assert!(!generation.parent().unwrap().join("CURRENT").exists());
    assert!(
        registry
            .create_staging_generation(instrument().uuid, &partition, one, one)
            .is_err()
    );
    let foreign = PartitionResolver::new(DAY / 24)
        .unwrap()
        .resolve(Timestamp(0))
        .unwrap();
    assert!(
        registry
            .create_staging_generation(instrument().uuid, &foreign, one, one)
            .is_err()
    );
    let unknown: InstrumentId = "019b2a1c-7f10-7000-8000-123456789abd".parse().unwrap();
    assert!(
        registry
            .create_staging_generation(unknown, &partition, one, one)
            .is_err()
    );
    for (file, values) in [
        (
            "exchange_ts.col",
            trades.iter().map(|t| t.exchange_ts().0).collect::<Vec<_>>(),
        ),
        (
            "receive_ts.col",
            trades.iter().map(|t| t.receive_ts().0).collect(),
        ),
        ("price.col", trades.iter().map(|t| t.price().0).collect()),
        (
            "quantity.col",
            trades.iter().map(|t| t.quantity().0).collect(),
        ),
    ] {
        assert_eq!(
            fs::read(generation.join(file)).unwrap(),
            values
                .iter()
                .flat_map(|n| n.to_le_bytes())
                .collect::<Vec<_>>()
        );
    }
    assert_eq!(fs::read(generation.join("side.col")).unwrap(), [0, 1, 2]);
    let payload: String = trades.iter().map(|t| t.trade_id()).collect();
    assert_eq!(
        fs::read(generation.join("trade_id.col")).unwrap(),
        payload.as_bytes()
    );
    let mut offsets = vec![0u64];
    for trade in &trades {
        offsets.push(offsets.last().unwrap() + trade.trade_id().len() as u64);
    }
    assert_eq!(
        fs::read(generation.join("trade_id.offsets")).unwrap(),
        offsets
            .iter()
            .flat_map(|n| n.to_le_bytes())
            .collect::<Vec<_>>()
    );
    for file in fs::read_dir(&generation).unwrap() {
        let bytes = fs::read(file.unwrap().path()).unwrap();
        assert!(
            !bytes
                .windows(36)
                .any(|window| window == instrument().uuid.to_string().as_bytes())
        );
    }
    assert_eq!(fs::read_dir(&generation).unwrap().count(), 14);
    let mut reader = RawColumnReader::open(&generation, 3, 256).unwrap();
    assert_eq!(reader.row_count(), 3);
    for trade in trades {
        assert_eq!(reader.next_trade().unwrap(), Some(trade));
    }
    assert_eq!(reader.next_trade().unwrap(), None);
    assert!(reader.read_row(3).is_err());
}

#[test]
fn raw_empty_files_and_offsets_have_exact_lengths() {
    let directory = TempDir::new().unwrap();
    write_raw_columns(directory.path(), &buffer(&[])).unwrap();
    for name in COLUMN_FILES {
        assert_eq!(
            fs::metadata(directory.path().join(name)).unwrap().len(),
            if name == "trade_id.offsets" { 8 } else { 0 }
        );
    }
    assert_eq!(
        RawColumnReader::open(directory.path(), 0, 256)
            .unwrap()
            .next_trade()
            .unwrap(),
        None
    );
    assert!(RawColumnReader::open(directory.path(), u64::MAX, 256).is_err());
    assert!(RawColumnReader::open(directory.path(), 0, 0).is_err());
}

#[test]
fn damaged_lengths_missing_files_and_offsets_fail_explicitly() {
    for name in COLUMN_FILES {
        let (_temp, path) = fixture();
        let column = path.join(name);
        let mut data = fs::read(&column).unwrap();
        data.pop();
        fs::write(&column, data).unwrap();
        assert!(RawColumnReader::open(&path, 3, 256).is_err(), "{name}");
        fs::remove_file(column).unwrap();
        assert!(RawColumnReader::open(&path, 3, 256).is_err());
    }
    for values in [
        vec![1, 10, 16, 22],
        vec![0, 10, 9, 22],
        vec![0, 0, 16, 22],
        vec![0, 10, 16, u64::MAX],
        vec![0, 10, 16, 21],
    ] {
        let (_temp, path) = fixture();
        write_offsets(&path, &values);
        assert!(RawColumnReader::open(&path, 3, 256).is_err(), "{values:?}");
    }
    let (_temp, path) = fixture();
    assert!(RawColumnReader::open(&path, 3, 1).is_err());
}

#[test]
fn corrupt_utf8_side_and_quantity_are_never_silently_skipped() {
    for (file, bytes) in [
        ("trade_id.col", vec![0xff; 22]),
        ("side.col", vec![3, 1, 2]),
        (
            "quantity.col",
            [0i64, 1, 42]
                .into_iter()
                .flat_map(i64::to_le_bytes)
                .collect(),
        ),
    ] {
        let (_temp, path) = fixture();
        fs::write(path.join(file), bytes).unwrap();
        let result =
            RawColumnReader::open(&path, 3, 256).and_then(|mut reader| reader.next_trade());
        assert!(result.is_err(), "{file}");
    }
}

#[test]
fn partial_output_is_unpublished_and_existing_files_are_never_replaced() {
    let temp = TempDir::new().unwrap();
    fs::write(temp.path().join("side.col"), b"evidence").unwrap();
    assert!(write_raw_columns(temp.path(), &buffer(&samples())).is_err());
    assert_eq!(fs::read(temp.path().join("side.col")).unwrap(), b"evidence");
    assert!(!temp.path().join("CURRENT").exists());
    let (_temp, path) = fixture();
    let original = fs::read(path.join("exchange_ts.col")).unwrap();
    assert!(write_raw_columns(&path, &buffer(&samples())).is_err());
    assert_eq!(fs::read(path.join("exchange_ts.col")).unwrap(), original);
}

#[test]
fn basic_metadata_rejects_false_commit_counts_and_unknown_fields() {
    let directory = TempDir::new().unwrap();
    let mut metadata = SegmentMetadata::empty(NonZeroU64::new(1).unwrap(), i64::MIN, 8192).unwrap();
    metadata.committed_rows = 1;
    assert!(metadata.write_new(directory.path()).is_err());
    metadata.committed_rows = 0;
    metadata.columns.get_mut("price").unwrap().data_bytes = 8;
    assert!(metadata.validate().is_err());
    let metadata = SegmentMetadata::empty(NonZeroU64::new(1).unwrap(), 0, 8192).unwrap();
    metadata.write_new(directory.path()).unwrap();
    let source = fs::read_to_string(directory.path().join("segment.meta")).unwrap();
    fs::write(
        directory.path().join("segment.meta"),
        format!("uuid = '{}'\n{source}", instrument().uuid),
    )
    .unwrap();
    assert!(SegmentMetadata::read(directory.path()).is_err());
}

#[cfg(unix)]
#[test]
fn symlinks_are_not_interpreted_as_storage_objects() {
    use std::os::unix::fs::symlink;
    let root = TempDir::new().unwrap();
    let target = TempDir::new().unwrap();
    let registry = Registry::open(root.path(), DAY).unwrap();
    let layout = registry.layout_path().to_path_buf();
    drop(registry);
    symlink(target.path(), layout.join(instrument().uuid.to_string())).unwrap();
    assert!(Registry::open(root.path(), DAY).is_err());
    let (_temp, path) = fixture();
    fs::remove_file(path.join("price.col")).unwrap();
    symlink(path.join("quantity.col"), path.join("price.col")).unwrap();
    assert!(RawColumnReader::open(&path, 3, 256).is_err());
}

#[test]
fn lock_probe_child() {
    let Some(path) = std::env::var_os("MDSE_M2_LOCK_PROBE_ROOT") else {
        return;
    };
    assert!(matches!(
        Registry::open(PathBuf::from(path), DAY),
        Err(StorageError::Locked)
    ));
}

#[test]
fn second_process_cannot_acquire_the_owned_root() {
    let root = TempDir::new().unwrap();
    let _registry = Registry::open(root.path(), DAY).unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "lock_probe_child", "--nocapture"])
        .env("MDSE_M2_LOCK_PROBE_ROOT", root.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
