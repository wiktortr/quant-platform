use crate::{Result, StorageError};
use chrono::{DateTime, NaiveDateTime, Utc};
use market_types::Timestamp;

const SECOND: i64 = 1_000_000_000;
const NAME_FORMAT: &str = "%Y-%m-%dT%H-%M-%SZ";

#[derive(Debug, Clone, Copy)]
pub struct PartitionResolver {
    interval_ns: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Partition {
    start_ns: i64,
    end_ns: i64,
    name: String,
}
impl Partition {
    pub fn start(&self) -> Timestamp {
        Timestamp(self.start_ns)
    }
    pub fn end(&self) -> Timestamp {
        Timestamp(self.end_ns)
    }
    pub fn name(&self) -> &str {
        &self.name
    }
}
impl PartitionResolver {
    pub fn new(interval_ns: i64) -> Result<Self> {
        if interval_ns <= 0 || interval_ns % SECOND != 0 {
            return Err(StorageError::Invalid(
                "partition width must be positive whole seconds",
            ));
        }
        Ok(Self { interval_ns })
    }
    pub fn interval_ns(self) -> i64 {
        self.interval_ns
    }
    pub fn resolve(self, timestamp: Timestamp) -> Result<Partition> {
        let start_ns = timestamp
            .0
            .div_euclid(self.interval_ns)
            .checked_mul(self.interval_ns)
            .ok_or(StorageError::Overflow)?;
        let end_ns = start_ns
            .checked_add(self.interval_ns)
            .ok_or(StorageError::Overflow)?;
        let date = DateTime::<Utc>::from_timestamp(start_ns.div_euclid(SECOND), 0)
            .ok_or(StorageError::Overflow)?;
        Ok(Partition {
            start_ns,
            end_ns,
            name: date.format(NAME_FORMAT).to_string(),
        })
    }
    pub fn parse(self, name: &str) -> Result<Partition> {
        if name.len() != 20 {
            return Err(StorageError::Invalid("invalid partition name"));
        }
        let date = NaiveDateTime::parse_from_str(name, NAME_FORMAT)
            .map_err(|_| StorageError::Invalid("invalid UTC partition name"))?;
        let ns = date
            .and_utc()
            .timestamp_nanos_opt()
            .ok_or(StorageError::Overflow)?;
        let partition = self.resolve(Timestamp(ns))?;
        if partition.name != name || partition.start_ns != ns {
            return Err(StorageError::Invalid(
                "noncanonical or unaligned partition name",
            ));
        }
        Ok(partition)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_second_partition_floors_negative_nanoseconds() {
        let resolver = PartitionResolver::new(SECOND).unwrap();
        assert_eq!(resolver.interval_ns(), SECOND);
        for (timestamp, start, end) in [
            (-SECOND - 1, -2 * SECOND, -SECOND),
            (-1, -SECOND, 0),
            (0, 0, SECOND),
            (SECOND - 1, 0, SECOND),
            (SECOND, SECOND, 2 * SECOND),
        ] {
            let partition = resolver.resolve(Timestamp(timestamp)).unwrap();
            assert_eq!(partition.start(), Timestamp(start));
            assert_eq!(partition.end(), Timestamp(end));
            assert_eq!(resolver.parse(partition.name()).unwrap(), partition);
        }
    }

    #[test]
    fn weekly_partitions_use_epoch_anchor_instead_of_calendar_weeks() {
        let week = 7 * 24 * 3600 * SECOND;
        let resolver = PartitionResolver::new(week).unwrap();
        assert_eq!(
            resolver.resolve(Timestamp(0)).unwrap().name(),
            "1970-01-01T00-00-00Z"
        );
        assert_eq!(
            resolver.resolve(Timestamp(-1)).unwrap().name(),
            "1969-12-25T00-00-00Z"
        );
        assert_eq!(
            resolver.resolve(Timestamp(week)).unwrap().name(),
            "1970-01-08T00-00-00Z"
        );
    }

    #[test]
    fn utc_names_roundtrip_leap_days_and_fixed_day_lengths() {
        let resolver = PartitionResolver::new(86_400 * SECOND).unwrap();
        let leap = resolver.parse("2024-02-29T00-00-00Z").unwrap();
        assert_eq!(leap.end().0 - leap.start().0, 86_400 * SECOND);
        assert_eq!(
            resolver.resolve(leap.end()).unwrap().name(),
            "2024-03-01T00-00-00Z"
        );
        assert!(matches!(
            resolver.parse("2023-02-29T00-00-00Z"),
            Err(StorageError::Invalid(_))
        ));
    }

    #[test]
    fn invalid_widths_and_unrepresentable_ranges_have_typed_errors() {
        for width in [0, -SECOND, SECOND - 1, i64::MAX] {
            assert!(matches!(
                PartitionResolver::new(width),
                Err(StorageError::Invalid(_))
            ));
        }
        let resolver = PartitionResolver::new(SECOND).unwrap();
        for timestamp in [i64::MIN, i64::MAX] {
            assert!(matches!(
                resolver.resolve(Timestamp(timestamp)),
                Err(StorageError::Overflow)
            ));
        }
        assert!(matches!(
            resolver.parse("9999-12-31T00-00-00Z"),
            Err(StorageError::Overflow)
        ));
    }

    #[test]
    fn noncanonical_unsafe_and_unaligned_names_are_rejected() {
        let resolver = PartitionResolver::new(3600 * SECOND).unwrap();
        for name in [
            "",
            "../1970-01-01",
            "1970-01-01T00:00:00Z",
            "1970-01-01T00-00-01Z",
            "1970-01-01T00-30-00Z",
            "1970-01-01T00-00-00z",
            "1970-01-01T00-00-60Z",
            "1970-13-01T00-00-00Z",
        ] {
            assert!(resolver.parse(name).is_err(), "{name}");
        }
    }
}
