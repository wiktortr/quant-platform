use crate::{
    Result, StorageError, buffer::ColumnBuffer, column::write_raw_columns, filesystem, index,
    segment::SegmentMetadata,
};
use std::{
    fs::{self, File, OpenOptions},
    io::{Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Boundary {
    Column(usize),
    Time,
    Integrity,
    BeforeMetadata,
    AfterMetadata,
    BeforeVisibility,
}

pub(crate) struct ActiveSegment {
    pub(crate) directory: PathBuf,
    pub(crate) metadata: SegmentMetadata,
    pub(crate) failed: bool,
}
fn writable(path: &Path, length: u64) -> Result<File> {
    let file = filesystem::open_regular(path)?;
    if file.metadata()?.len() != length {
        return Err(StorageError::Corrupt("unexpected active file length"));
    }
    drop(file);
    let mut file = OpenOptions::new().write(true).open(path)?;
    file.seek(SeekFrom::Start(length))?;
    Ok(file)
}
impl ActiveSegment {
    pub(crate) fn publish_initial(
        staging: &Path,
        metadata: SegmentMetadata,
        empty: &ColumnBuffer,
    ) -> Result<Self> {
        if metadata.committed_rows != 0 || !empty.is_empty() {
            return Err(StorageError::Invalid("initial generation must be empty"));
        }
        write_raw_columns(staging, empty)?;
        File::create_new(staging.join("time.idx"))?;
        File::create_new(staging.join("integrity.idx"))?;
        metadata.write_new(staging)?;
        for entry in fs::read_dir(staging)? {
            filesystem::open_regular(&entry?.path())?.sync_all()?;
        }
        filesystem::sync_directory(staging)?;
        let segment = staging
            .parent()
            .ok_or(StorageError::Invalid("missing segment directory"))?;
        let directory = segment.join(format!("gen_{:06}", metadata.generation));
        if fs::symlink_metadata(&directory).is_ok() {
            return Err(StorageError::Corrupt("generation already exists"));
        }
        fs::rename(staging, &directory)?;
        let mut current = File::create_new(segment.join("CURRENT.tmp"))?;
        writeln!(current, "gen_{:06}", metadata.generation)?;
        current.sync_all()?;
        fs::rename(segment.join("CURRENT.tmp"), segment.join("CURRENT"))?;
        filesystem::sync_directory(segment)?;
        filesystem::sync_directory(
            segment
                .parent()
                .ok_or(StorageError::Invalid("missing partition"))?,
        )?;
        Ok(Self {
            directory,
            metadata,
            failed: false,
        })
    }
    pub(crate) fn flush(&mut self, buffer: &mut ColumnBuffer, sync: bool) -> Result<()> {
        self.flush_with(buffer, sync, &mut |_| Ok(()))
    }
    pub(crate) fn flush_with(
        &mut self,
        buffer: &mut ColumnBuffer,
        sync: bool,
        fault: &mut impl FnMut(Boundary) -> Result<()>,
    ) -> Result<()> {
        if self.failed {
            return Err(StorageError::Unavailable);
        }
        if buffer.is_empty() {
            return Ok(());
        }
        let result = self.commit(buffer, sync, fault);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn commit(
        &mut self,
        buffer: &mut ColumnBuffer,
        sync: bool,
        fault: &mut impl FnMut(Boundary) -> Result<()>,
    ) -> Result<()> {
        let mut next = self.metadata.clone();
        next.label_bytes =
            crate::execution::write(&self.directory, buffer, next.label_bytes, false, sync)?;
        next.committed_rows = next
            .committed_rows
            .checked_add(buffer.len() as u64)
            .ok_or(StorageError::Overflow)?;
        let blocks = (buffer.len() as u64).div_ceil(u64::from(next.block_rows));
        next.committed_blocks = next
            .committed_blocks
            .checked_add(blocks)
            .ok_or(StorageError::Overflow)?;
        for (number, (name, values)) in [
            ("exchange_ts", &buffer.exchange_ts),
            ("receive_ts", &buffer.receive_ts),
            ("price", &buffer.price),
            ("quantity", &buffer.quantity),
        ]
        .into_iter()
        .enumerate()
        {
            let descriptor = &mut next
                .columns
                .get_mut(name)
                .ok_or(StorageError::Corrupt("missing column"))?;
            let mut file = writable(
                &self.directory.join(format!("{name}.col")),
                descriptor.data_bytes,
            )?;
            for value in values {
                file.write_all(&value.to_le_bytes())?;
            }
            descriptor.data_bytes = next
                .committed_rows
                .checked_mul(8)
                .ok_or(StorageError::Overflow)?;
            descriptor.original_bytes = descriptor.data_bytes;
            if sync {
                file.sync_all()?;
            }
            fault(Boundary::Column(number))?;
        }
        for (number, name, bytes) in [
            (4, "side", &buffer.side),
            (5, "trade_id", &buffer.trade_ids),
        ] {
            let descriptor = next
                .columns
                .get_mut(name)
                .ok_or(StorageError::Corrupt("missing column"))?;
            let mut file = writable(
                &self.directory.join(format!("{name}.col")),
                descriptor.data_bytes,
            )?;
            file.write_all(bytes)?;
            descriptor.data_bytes = descriptor
                .data_bytes
                .checked_add(bytes.len() as u64)
                .ok_or(StorageError::Overflow)?;
            descriptor.original_bytes = descriptor.data_bytes;
            if sync {
                file.sync_all()?;
            }
            fault(Boundary::Column(number))?;
        }
        let base = self.metadata.columns["trade_id"].data_bytes;
        let mut offsets = writable(
            &self.directory.join("trade_id.offsets"),
            self.metadata.trade_id_offsets.data_bytes,
        )?;
        for offset in &buffer.offsets[1..] {
            offsets.write_all(
                &base
                    .checked_add(*offset)
                    .ok_or(StorageError::Overflow)?
                    .to_le_bytes(),
            )?;
        }
        if sync {
            offsets.sync_all()?;
        }
        drop(offsets);
        fault(Boundary::Column(6))?;
        next.trade_id_offsets.data_bytes = next
            .committed_rows
            .checked_add(1)
            .and_then(|n| n.checked_mul(8))
            .ok_or(StorageError::Overflow)?;
        next.trade_id_offsets.original_bytes = next.trade_id_offsets.data_bytes;
        for name in ["time", "integrity"] {
            let old = &self.metadata.indexes[name];
            let mut file = writable(&self.directory.join(format!("{name}.idx")), old.data_bytes)?;
            for from in (0..buffer.len()).step_by(next.block_rows as usize) {
                let to = buffer
                    .len()
                    .min(from.saturating_add(next.block_rows as usize));
                let bytes = if name == "time" {
                    index::block(buffer, from, to, self.metadata.committed_rows)?.encode()
                } else {
                    index::checksums(buffer, from, to, base)?
                };
                file.write_all(&bytes)?;
            }
            if sync {
                file.sync_all()?;
            }
            let size = next
                .committed_blocks
                .checked_mul(32)
                .ok_or(StorageError::Overflow)?;
            let descriptor = next
                .indexes
                .get_mut(name)
                .ok_or(StorageError::Corrupt("missing index"))?;
            descriptor.data_bytes = size;
            descriptor.original_bytes = size;
            fault(if name == "time" {
                Boundary::Time
            } else {
                Boundary::Integrity
            })?;
        }
        let (min, max) = index::extrema(&buffer.exchange_ts)?;
        next.min_exchange_ts = Some(next.min_exchange_ts.map_or(min, |v| v.min(min)));
        next.max_exchange_ts = Some(next.max_exchange_ts.map_or(max, |v| v.max(max)));
        next.index_checksums = Some(crate::recovery::index_checksums(&self.directory, &next)?);
        next.validate()?;
        for (name, size) in next.file_lengths() {
            if filesystem::open_regular(&self.directory.join(name))?
                .metadata()?
                .len()
                != size
            {
                return Err(StorageError::Corrupt("post-append file length mismatch"));
            }
        }
        fault(Boundary::BeforeMetadata)?;
        // Metadata may have been renamed even if directory synchronization fails.
        let publication = filesystem::atomic_metadata(&self.directory.join("segment.meta"), &next)
            .and_then(|()| fault(Boundary::AfterMetadata))
            .and_then(|()| fault(Boundary::BeforeVisibility));
        match publication {
            Ok(()) => {
                self.metadata = next;
                buffer.clear();
                Ok(())
            }
            Err(error) => {
                if SegmentMetadata::read(&self.directory).is_ok_and(|published| published == next) {
                    self.metadata = next;
                    buffer.clear();
                }
                Err(error)
            }
        }
    }
    pub(crate) fn stop_assigning(&mut self) -> Result<()> {
        if self.failed {
            return Err(StorageError::Unavailable);
        }
        let mut next = self.metadata.clone();
        next.state = "sealing".into();
        next.validate()?;
        if let Err(error) = filesystem::atomic_metadata(&self.directory.join("segment.meta"), &next)
        {
            self.failed = true;
            return Err(error);
        }
        self.metadata = next;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{column::RawColumnReader, recovery};
    use market_types::{FixedPoint, Timestamp, Trade, TradeSide};
    fn row(ts: i64, id: &str) -> Trade {
        Trade::new(
            Timestamp(ts),
            Timestamp(-1),
            FixedPoint(i64::MIN),
            FixedPoint(1),
            TradeSide::Buy,
            id.into(),
            32,
        )
        .unwrap()
    }
    fn fixture() -> (tempfile::TempDir, ActiveSegment, ColumnBuffer) {
        let root = tempfile::tempdir().unwrap();
        let staging = root.path().join("000001/gen_000001.tmp");
        fs::create_dir_all(&staging).unwrap();
        let buffer = ColumnBuffer::new(16, 4096, 32).unwrap();
        let metadata = SegmentMetadata::empty(std::num::NonZeroU64::new(1).unwrap(), 0, 2).unwrap();
        let active = ActiveSegment::publish_initial(&staging, metadata, &buffer).unwrap();
        (root, active, buffer)
    }
    #[test]
    fn multiple_partial_flushes_keep_exact_prefixes_offsets_and_block_coverage() {
        let (_root, mut active, mut buffer) = fixture();
        let trades = [row(2, "ą"), row(1, "x"), row(1, "yz"), row(0, "last")];
        for trade in &trades[..3] {
            buffer.push(trade).unwrap();
        }
        active.flush(&mut buffer, true).unwrap();
        assert!(buffer.is_empty());
        buffer.push(&trades[3]).unwrap();
        active.flush(&mut buffer, false).unwrap();
        assert_eq!(active.metadata.committed_rows, 4);
        assert_eq!(active.metadata.committed_blocks, 3);
        assert_eq!(active.metadata.min_exchange_ts, Some(0));
        assert_eq!(active.metadata.max_exchange_ts, Some(2));
        recovery::validate_prefix(&active.directory, &active.metadata, 32).unwrap();
        let mut reader =
            RawColumnReader::open_committed(&active.directory, &active.metadata, 32).unwrap();
        for trade in trades {
            assert_eq!(reader.next_trade().unwrap(), Some(trade));
        }
        assert!(reader.next_trade().unwrap().is_none());
        active.stop_assigning().unwrap();
        assert_eq!(
            SegmentMetadata::read(&active.directory).unwrap().state,
            "sealing"
        );
    }
    #[test]
    fn failure_at_every_flush_boundary_never_exposes_partial_columns_or_duplicates() {
        let points = [
            Boundary::Column(0),
            Boundary::Column(1),
            Boundary::Column(2),
            Boundary::Column(3),
            Boundary::Column(4),
            Boundary::Column(5),
            Boundary::Column(6),
            Boundary::Time,
            Boundary::Integrity,
            Boundary::BeforeMetadata,
            Boundary::AfterMetadata,
            Boundary::BeforeVisibility,
        ];
        for point in points {
            let (_root, mut active, mut buffer) = fixture();
            buffer.push(&row(0, "base")).unwrap();
            active.flush(&mut buffer, false).unwrap();
            buffer.push(&row(1, "tail-ą")).unwrap();
            buffer.push(&row(2, "tail")).unwrap();
            let mut inject = |boundary| {
                if boundary == point {
                    Err(StorageError::Io(std::io::Error::other(
                        "injected disk failure",
                    )))
                } else {
                    Ok(())
                }
            };
            assert!(
                active.flush_with(&mut buffer, false, &mut inject).is_err(),
                "{point:?}"
            );
            assert!(active.failed);
            assert!(matches!(
                active.flush(&mut buffer, false),
                Err(StorageError::Unavailable)
            ));
            let published = SegmentMetadata::read(&active.directory).unwrap();
            let after_publication =
                matches!(point, Boundary::AfterMetadata | Boundary::BeforeVisibility);
            assert_eq!(
                published.committed_rows,
                if after_publication { 3 } else { 1 },
                "{point:?}"
            );
            assert_eq!(buffer.len(), if after_publication { 0 } else { 2 });
            let mut reader =
                RawColumnReader::open_committed(&active.directory, &published, 32).unwrap();
            let mut count = 0;
            while reader.next_trade().unwrap().is_some() {
                count += 1;
            }
            assert_eq!(count, published.committed_rows);
            recovery::recover(&active.directory, &published, 32).unwrap();
            for (file, size) in published.file_lengths() {
                assert_eq!(
                    fs::metadata(active.directory.join(file)).unwrap().len(),
                    size
                );
            }
        }
    }
    #[test]
    fn corrupted_committed_prefix_is_not_truncated_or_silently_reduced() {
        for file in ["price.col", "trade_id.offsets", "time.idx", "integrity.idx"] {
            let (_root, mut active, mut buffer) = fixture();
            buffer.push(&row(0, "test")).unwrap();
            active.flush(&mut buffer, false).unwrap();
            let path = active.directory.join(file);
            let mut bytes = fs::read(&path).unwrap();
            bytes[0] ^= 1;
            bytes.extend_from_slice(b"evidence");
            fs::write(&path, &bytes).unwrap();
            assert!(
                recovery::recover(&active.directory, &active.metadata, 32).is_err(),
                "{file}"
            );
            assert_eq!(fs::read(path).unwrap(), bytes);
            assert_eq!(
                SegmentMetadata::read(&active.directory)
                    .unwrap()
                    .committed_rows,
                1
            );
        }
    }
    #[test]
    fn uncommitted_tails_and_stale_metadata_temporary_are_removed_after_validation() {
        let (_root, active, _buffer) = fixture();
        for (file, _) in active.metadata.file_lengths() {
            OpenOptions::new()
                .append(true)
                .open(active.directory.join(file))
                .unwrap()
                .write_all(b"tail")
                .unwrap();
        }
        fs::write(
            active.directory.join("segment.meta.tmp"),
            "incomplete metadata",
        )
        .unwrap();
        recovery::recover(&active.directory, &active.metadata, 32).unwrap();
        assert!(!active.directory.join("segment.meta.tmp").exists());
        for (file, size) in active.metadata.file_lengths() {
            assert_eq!(
                fs::metadata(active.directory.join(file)).unwrap().len(),
                size
            );
        }
    }
    #[test]
    fn missing_committed_file_and_failed_segment_block_further_mutations() {
        let (_root, mut active, mut buffer) = fixture();
        buffer.push(&row(0, "x")).unwrap();
        active.flush(&mut buffer, false).unwrap();
        fs::remove_file(active.directory.join("side.col")).unwrap();
        assert!(recovery::recover(&active.directory, &active.metadata, 32).is_err());
        buffer.push(&row(1, "y")).unwrap();
        assert!(active.flush(&mut buffer, false).is_err());
        assert!(active.stop_assigning().is_err());
    }
}
