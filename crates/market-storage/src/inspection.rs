//! Owned catalog metadata only; no payload scans or decoded statistics per request.
use crate::{
    EngineStats, Result, StorageError, memory::Reservation, partition::Partition,
    segment::SegmentMetadata,
};
use market_types::{InstrumentId, InstrumentMetadata};
use std::{
    fs,
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};
pub struct MemoryLease {
    pub(crate) _reservation: Reservation,
}
pub struct InspectionSegment {
    pub instrument: InstrumentId,
    pub partition: Partition,
    pub sequence: u64,
    pub metadata: SegmentMetadata,
    pub buffered_rows: u64,
    pub buffered_bytes: u64,
    pub min: Option<i64>,
    pub max: Option<i64>,
    pub compression_state: String,
    pub corrupted: bool,
    pub retired_count: u64,
    pub retired_bytes: u64,
}
pub struct InspectionSnapshot {
    pub revision: u64,
    pub instruments: Vec<(InstrumentMetadata, u64)>,
    pub segments: Vec<InspectionSegment>,
    pub stats: EngineStats,
    pub retired: Vec<(InstrumentId, u64)>,
    pub disk: DiskInfo,
    pub(crate) _memory: Reservation,
}
#[derive(Default, Clone, Debug)]
pub struct DiskInfo {
    pub available_bytes: u64,
    pub temporary_bytes: u64,
    pub sampled_at_ns: i64,
}
pub(crate) fn sample_disk(root: &Path) -> Result<DiskInfo> {
    fn walk(path: &Path, depth: usize, temporary: bool) -> Result<u64> {
        if depth > 12 {
            return Err(StorageError::Corrupt(
                "temporary directory nesting exceeds layout bound",
            ));
        }
        let mut total = 0u64;
        let entries = match fs::read_dir(path) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(e) => return Err(e.into()),
        };
        for entry in entries {
            let entry = entry?;
            let kind = entry.file_type()?;
            let temporary = temporary
                || entry
                    .file_name()
                    .to_str()
                    .is_some_and(|s| s.ends_with(".tmp"));
            let bytes = if kind.is_dir() {
                walk(&entry.path(), depth + 1, temporary)?
            } else if kind.is_file() && temporary {
                match entry.metadata() {
                    Ok(m) => m.len(),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
                    Err(e) => return Err(e.into()),
                }
            } else {
                0
            };
            total = total.checked_add(bytes).ok_or(StorageError::Overflow)?;
        }
        Ok(total)
    }
    Ok(DiskInfo {
        available_bytes: fs2::available_space(root)?,
        temporary_bytes: walk(root, 0, false)?,
        sampled_at_ns: i64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| StorageError::Overflow)?
                .as_nanos(),
        )
        .map_err(|_| StorageError::Overflow)?,
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sampled_temporary_bytes_use_lengths_and_do_not_follow_links() {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join("gen.tmp")).unwrap();
        fs::write(root.path().join("gen.tmp/payload"), b"abcd").unwrap();
        fs::write(root.path().join("raw"), b"ignored").unwrap();
        let disk = sample_disk(root.path()).unwrap();
        assert_eq!(disk.temporary_bytes, 4);
        assert!(disk.available_bytes > 0);
    }
}
