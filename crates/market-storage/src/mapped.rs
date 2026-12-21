//! The only unsafe boundary in market-storage. Only immutable pinned generations
//! may be mapped. Their shared directory-owner guard excludes another writer;
//! retirement never truncates files and waits until every generation pin drops.
use crate::{Result, StorageError, memory::Reservation};
use std::{fs::File, sync::Arc};

pub(crate) struct MappedFile {
    mapping: memmap2::Mmap,
    _file: File,
    _owner: Arc<File>,
    _generation: Arc<()>,
    _fd: Reservation,
    _map: Reservation,
    _virtual_bytes: Reservation,
}
impl MappedFile {
    pub(crate) fn new(
        file: File,
        length: usize,
        owner: Arc<File>,
        generation: Arc<()>,
        fd: Reservation,
        map: Reservation,
        virtual_bytes: Reservation,
    ) -> Result<Self> {
        if length == 0 || length > isize::MAX as usize {
            return Err(StorageError::Invalid("invalid mapping length"));
        }
        // SAFETY: callers supply only sealed generations while holding an owning
        // generation pin and the data-root lock. Engine code never writes/truncates
        // these files. All offsets are checked separately before accessing bytes.
        // The supported local filesystem must not be modified by noncooperating
        // external processes (the OS lock is advisory).
        let mapping = unsafe { memmap2::MmapOptions::new().len(length).map(&file) }?;
        Ok(Self {
            mapping,
            _file: file,
            _owner: owner,
            _generation: generation,
            _fd: fd,
            _map: map,
            _virtual_bytes: virtual_bytes,
        })
    }
    pub(crate) fn range(&self, start: u64, length: usize) -> Result<&[u8]> {
        let start = usize::try_from(start).map_err(|_| StorageError::Overflow)?;
        let end = start.checked_add(length).ok_or(StorageError::Overflow)?;
        self.mapping
            .get(start..end)
            .ok_or(StorageError::Corrupt("mapped range outside file"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::MemoryBudget;
    #[test]
    fn immutable_mapping_checks_ranges_and_releases_leases() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("column");
        std::fs::write(&path, [1, 2, 3, 4]).unwrap();
        let budget = MemoryBudget::new(100);
        let map = MappedFile::new(
            File::open(&path).unwrap(),
            4,
            Arc::new(File::open(root.path()).unwrap()),
            Arc::new(()),
            budget.reserve(1).unwrap(),
            budget.reserve(1).unwrap(),
            budget.reserve(4).unwrap(),
        )
        .unwrap();
        assert_eq!(map.range(1, 2).unwrap(), [2, 3]);
        assert!(map.range(4, 1).is_err());
        assert!(map.range(u64::MAX, 8).is_err());
        assert_eq!(budget.used(), 6);
        drop(map);
        assert_eq!(budget.used(), 0);
    }
}
