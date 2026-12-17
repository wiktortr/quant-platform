use market_storage::{
    buffer::ColumnBuffer,
    column::{RawColumnReader, write_raw_columns},
    partition::PartitionResolver,
    segment::SegmentMetadata,
};
use market_types::{FixedPoint, Timestamp, Trade, TradeSide};
use proptest::prelude::*;
use std::fs;
use tempfile::TempDir;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    #[test]
    fn raw_columns_preserve_arbitrary_values_and_utf8(
        rows in prop::collection::vec((any::<i64>(), any::<i64>(), any::<i64>(), 1..=i64::MAX, 0u8..3,
            prop::collection::vec(any::<char>(), 1..16)), 0..32)
    ) {
        let temp = TempDir::new().unwrap();
        let mut buffer = ColumnBuffer::new(32, 16_384, 64).unwrap();
        let trades: Vec<_> = rows.into_iter().map(|(exchange, receive, price, quantity, side, id)|
            Trade::new(Timestamp(exchange), Timestamp(receive), FixedPoint(price), FixedPoint(quantity), TradeSide::try_from(side).unwrap(), id.into_iter().collect(), 64).unwrap()).collect();
        for row in &trades { buffer.push(row).unwrap(); }
        prop_assert!(buffer.allocated_bytes().unwrap() <= 16_384);
        write_raw_columns(temp.path(), &buffer).unwrap();
        let mut reader = RawColumnReader::open(temp.path(), trades.len() as u64, 64).unwrap();
        for row in &trades { prop_assert_eq!(reader.next_trade().unwrap(), Some(row.clone())); }
        prop_assert_eq!(reader.next_trade().unwrap(), None);
    }

    #[test]
    fn partition_math_matches_wide_integer_reference(timestamp in any::<i64>(), seconds in 1i64..604_801) {
        let width = seconds * 1_000_000_000;
        let start = i128::from(timestamp).div_euclid(i128::from(width)) * i128::from(width);
        let end = start + i128::from(width);
        let resolver = PartitionResolver::new(width).unwrap();
        match resolver.resolve(Timestamp(timestamp)) {
            Ok(partition) => {
                prop_assert_eq!(i128::from(partition.start().0), start);
                prop_assert_eq!(i128::from(partition.end().0), end);
                prop_assert!(partition.start().0 <= timestamp && timestamp < partition.end().0);
                prop_assert_eq!(resolver.parse(partition.name()).unwrap(), partition);
            }
            Err(_) => prop_assert!(start < i128::from(i64::MIN) || end > i128::from(i64::MAX)),
        }
    }

    #[test]
    fn arbitrary_offset_bytes_are_bounded_and_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..64)) {
        let temp = TempDir::new().unwrap();
        let mut buffer = ColumnBuffer::new(1, 50, 1).unwrap();
        let trade = Trade::new(Timestamp(0), Timestamp(0), FixedPoint(0), FixedPoint(1), TradeSide::Buy, "x".into(), 1).unwrap();
        buffer.push(&trade).unwrap();
        write_raw_columns(temp.path(), &buffer).unwrap();
        fs::write(temp.path().join("trade_id.offsets"), &bytes).unwrap();
        if let Ok(mut reader) = RawColumnReader::open(temp.path(), 1, 1) {
            let expected: Vec<_> = [0u64, 1].into_iter().flat_map(u64::to_le_bytes).collect();
            prop_assert_eq!(bytes, expected);
            prop_assert_eq!(reader.next_trade().unwrap(), Some(trade));
        }
    }

    #[test]
    fn malformed_segment_metadata_never_panics(bytes in prop::collection::vec(any::<u8>(), 0..512)) {
        let temp = TempDir::new().unwrap();
        fs::write(temp.path().join("segment.meta"), bytes).unwrap();
        let _ = SegmentMetadata::read(temp.path());
    }
}
