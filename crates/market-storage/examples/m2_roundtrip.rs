//! A temporary unpublished fixture, not a durable ingestion service.
use market_storage::{
    Registry,
    buffer::ColumnBuffer,
    column::{RawColumnReader, write_raw_columns},
    segment::SegmentMetadata,
};
use market_types::{FixedPoint, InstrumentMetadata, Scale, Timestamp, Trade, TradeSide};
use std::num::NonZeroU64;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let metadata = InstrumentMetadata {
        uuid: "019b2a1c-7f10-7000-8000-123456789abc".parse()?,
        price_scale: Scale::new(8)?,
        quantity_scale: Scale::new(6)?,
    };
    let mut registry = Registry::open(root.path(), 86_400_000_000_000)?;
    registry.register_instrument(metadata)?;
    drop(registry);
    let mut registry = Registry::open(root.path(), 86_400_000_000_000)?;
    if registry.instrument_metadata(metadata.uuid)? != metadata {
        return Err("metadata round-trip failed".into());
    }
    let original = Trade::new(
        Timestamp(-1),
        Timestamp(0),
        FixedPoint(-12_345),
        FixedPoint(100),
        TradeSide::Buy,
        "source-trade-ą".into(),
        256,
    )?;
    let partition = registry
        .partition_resolver()
        .resolve(original.exchange_ts())?;
    let one = NonZeroU64::new(1).ok_or("invalid generation")?;
    let staging = registry.create_staging_generation(metadata.uuid, &partition, one, one)?;
    let mut buffer = ColumnBuffer::new(8192, 4 * 1_048_576, 256)?;
    buffer.push(&original)?;
    write_raw_columns(&staging, &buffer)?;
    SegmentMetadata::empty(one, 0, 8192)?.write_new(&staging)?;
    let mut reader = RawColumnReader::open(&staging, 1, 256)?;
    if reader.next_trade()? != Some(original) || reader.next_trade()?.is_some() {
        return Err("raw trade round-trip failed".into());
    }
    println!(
        "M2: instrument metadata restored; one trade round-tripped exactly in {}. No rows published; temporary files removed on exit.",
        partition.name()
    );
    Ok(())
}
