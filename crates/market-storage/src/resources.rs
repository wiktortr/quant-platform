use crate::{
    Result, StorageError, filesystem,
    mapped::MappedFile,
    memory::{MemoryBudget, Reservation},
};
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::Path,
    sync::Arc,
};

pub(crate) struct Resources {
    fds: Arc<MemoryBudget>,
    maps: Arc<MemoryBudget>,
    virtual_bytes: Arc<MemoryBudget>,
    pub(crate) mmap: bool,
    budget: Arc<MemoryBudget>,
}
impl Resources {
    pub(crate) fn index_handle(&self) -> Result<Reservation> {
        self.fds.reserve(1)
    }
    #[cfg(test)]
    pub(crate) fn new(open: usize, mapped: usize, virtual_bytes: usize, mmap: bool) -> Arc<Self> {
        Self::with_budget(open, mapped, MemoryBudget::new(virtual_bytes), mmap, 16)
    }
    pub(crate) fn with_budget(
        open: usize,
        mapped: usize,
        budget: Arc<MemoryBudget>,
        mmap: bool,
        reserved: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            fds: MemoryBudget::new(open.saturating_sub(reserved)),
            maps: MemoryBudget::new(mapped),
            virtual_bytes: MemoryBudget::new(budget.available()),
            budget,
            mmap,
        })
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn logical(
        &self,
        directory: &Path,
        metadata: &crate::segment::SegmentMetadata,
        name: &str,
        prefix: u64,
        owner: Arc<File>,
        pin: Arc<()>,
        limit: usize,
    ) -> Result<ColumnRead> {
        if metadata.codec == "zstd"
            && let Some(column) = crate::compression::COLUMN_NAMES
                .iter()
                .position(|c| name == format!("{c}.col"))
        {
            let data = self.open(
                &directory.join(format!("{name}.zst")),
                metadata.columns[crate::compression::COLUMN_NAMES[column]].data_bytes,
                true,
                Arc::clone(&owner),
                Arc::clone(&pin),
            )?;
            let index = self.open(
                &directory.join("compression.idx"),
                metadata.indexes["compression"].data_bytes,
                true,
                owner,
                pin,
            )?;
            return Ok(ColumnRead::Compressed(Box::new(
                crate::compression::FrameReader::open(
                    data,
                    index,
                    column as u8,
                    metadata,
                    limit,
                    Arc::clone(&self.budget),
                )?,
            )));
        }
        self.open(
            &directory.join(name),
            prefix,
            metadata.state == "sealed",
            owner,
            pin,
        )
    }
    pub(crate) fn open(
        &self,
        path: &Path,
        prefix: u64,
        immutable: bool,
        owner: Arc<File>,
        generation: Arc<()>,
    ) -> Result<ColumnRead> {
        let fd = self.fds.reserve(1)?;
        let file = filesystem::open_regular(path)?;
        let actual = file.metadata()?.len();
        if actual < prefix || (immutable && actual != prefix) {
            return Err(StorageError::Corrupt(
                "column/index size differs from pinned metadata",
            ));
        }
        if self.mmap && immutable && prefix != 0 {
            let length = usize::try_from(prefix).map_err(|_| StorageError::Overflow)?;
            let map = self.maps.reserve(1)?;
            let bytes = self.virtual_bytes.reserve(length)?;
            Ok(ColumnRead::Mapped(MappedFile::new(
                file, length, owner, generation, fd, map, bytes,
            )?))
        } else {
            Ok(ColumnRead::Positional {
                file,
                prefix,
                _fd: fd,
            })
        }
    }
}
pub(crate) enum ColumnRead {
    Compressed(Box<crate::compression::FrameReader>),
    Mapped(MappedFile),
    Positional {
        file: File,
        prefix: u64,
        _fd: Reservation,
    },
}
impl ColumnRead {
    pub(crate) fn mapped_opens(&self) -> u64 {
        match self {
            Self::Mapped(_) => 1,
            Self::Compressed(reader) => reader.mapped_opens(),
            Self::Positional { .. } => 0,
        }
    }

    pub(crate) fn read(&mut self, start: u64, bytes: &mut [u8]) -> Result<()> {
        match self {
            Self::Compressed(reader) => reader.read(start, bytes)?,
            Self::Mapped(file) => bytes.copy_from_slice(file.range(start, bytes.len())?),
            Self::Positional { file, prefix, .. } => {
                if start
                    .checked_add(bytes.len() as u64)
                    .is_none_or(|end| end > *prefix)
                {
                    return Err(StorageError::Corrupt("read exceeds pinned prefix"));
                }
                file.seek(SeekFrom::Start(start))?;
                file.read_exact(bytes)?;
            }
        }
        Ok(())
    }
    pub(crate) fn crc(&mut self, start: u64, length: u64) -> Result<u32> {
        let mut hash = crc32fast::Hasher::new();
        let mut offset = start;
        let mut remaining = length;
        let mut bytes = [0u8; 8192];
        while remaining > 0 {
            let count = usize::try_from(remaining.min(bytes.len() as u64))
                .map_err(|_| StorageError::Overflow)?;
            self.read(offset, &mut bytes[..count])?;
            hash.update(&bytes[..count]);
            offset = offset
                .checked_add(count as u64)
                .ok_or(StorageError::Overflow)?;
            remaining -= count as u64;
        }
        Ok(hash.finalize())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn descriptor_limits_and_prefix_bounds_apply_to_positional_reads() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("column");
        std::fs::write(&path, b"abcdTAIL").unwrap();
        let resources = Resources::new(17, 1, 16, false);
        let owner = Arc::new(File::open(root.path()).unwrap());
        let mut read = resources
            .open(&path, 4, false, Arc::clone(&owner), Arc::new(()))
            .unwrap();
        assert!(
            resources
                .open(&path, 4, false, Arc::clone(&owner), Arc::new(()))
                .is_err()
        );
        assert_eq!(read.crc(0, 4).unwrap(), crc32fast::hash(b"abcd"));
        assert!(read.read(4, &mut [0]).is_err());
        drop(read);
        assert!(resources.open(&path, 4, true, owner, Arc::new(())).is_err());
    }
    #[test]
    fn mapping_count_and_virtual_byte_limits_release_on_failed_admission() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("column");
        std::fs::write(&path, b"abcd").unwrap();
        let owner = Arc::new(File::open(root.path()).unwrap());
        let resources = Resources::new(32, 1, 16, true);
        let first = resources
            .open(&path, 4, true, Arc::clone(&owner), Arc::new(()))
            .unwrap();
        assert!(
            resources
                .open(&path, 4, true, Arc::clone(&owner), Arc::new(()))
                .is_err()
        );
        assert_eq!(resources.fds.used(), 1);
        assert_eq!(resources.maps.used(), 1);
        drop(first);
        assert_eq!(resources.fds.used(), 0);
        assert_eq!(resources.maps.used(), 0);
        assert_eq!(resources.virtual_bytes.used(), 0);
        let tight = Resources::new(32, 1, 3, true);
        assert!(tight.open(&path, 4, true, owner, Arc::new(())).is_err());
        assert_eq!(tight.maps.used(), 0);
        assert_eq!(tight.fds.used(), 0);
    }
}
