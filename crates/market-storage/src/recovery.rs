//! Validate a selected raw prefix before truncating only unpublished physical tails.
use crate::{
    Registry, Result, StorageError, column::RawColumnReader, filesystem, index::TimeBlock,
    segment::SegmentMetadata,
};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
};

pub(crate) fn sequence(name: &str) -> Result<u64> {
    if name.len() < 6 || !name.bytes().all(|b| b.is_ascii_digit()) {
        return Err(StorageError::Corrupt("invalid numeric directory name"));
    }
    let value = name
        .parse::<u64>()
        .map_err(|_| StorageError::Corrupt("numeric name overflow"))?;
    if value == 0 || format!("{value:06}") != name {
        return Err(StorageError::Corrupt("noncanonical sequence name"));
    }
    Ok(value)
}
pub(crate) fn selected(segment: &Path) -> Result<Option<(PathBuf, SegmentMetadata)>> {
    filesystem::directory(segment)?;
    let current = segment.join("CURRENT");
    let mut file = match filesystem::open_regular(&current) {
        Ok(file) => file,
        Err(StorageError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
            for entry in fs::read_dir(segment)? {
                let entry = entry?;
                if !entry
                    .file_name()
                    .to_str()
                    .is_some_and(|s| s.ends_with(".tmp"))
                {
                    return Err(StorageError::Corrupt(
                        "CURRENT missing from a non-staging segment",
                    ));
                }
            }
            return Ok(None);
        }
        Err(e) => return Err(e),
    };
    if file.metadata()?.len() > 64 {
        return Err(StorageError::Corrupt("CURRENT exceeds 64 bytes"));
    }
    let mut text = String::new();
    file.by_ref().take(65).read_to_string(&mut text)?;
    let name = text.strip_suffix('\n').unwrap_or(&text);
    let value = sequence(
        name.strip_prefix("gen_")
            .ok_or(StorageError::Corrupt("invalid CURRENT"))?,
    )?;
    if text.len() > 64 {
        return Err(StorageError::Corrupt("CURRENT exceeds 64 bytes"));
    }
    let directory = segment.join(name);
    filesystem::directory(&directory)?;
    let metadata = SegmentMetadata::read(&directory)?;
    if metadata.generation != value {
        return Err(StorageError::Corrupt(
            "CURRENT/metadata generation mismatch",
        ));
    }
    Ok(Some((directory, metadata)))
}
pub(crate) fn crc_range(path: &Path, start: u64, length: u64, prefix: u64) -> Result<u32> {
    if start.checked_add(length).is_none_or(|end| end > prefix) {
        return Err(StorageError::Corrupt(
            "checksum range exceeds committed file",
        ));
    }
    let mut file = filesystem::open_regular(path)?;
    file.seek(SeekFrom::Start(start))?;
    let mut hash = crc32fast::Hasher::new();
    let mut remaining = length;
    let mut bytes = [0u8; 8192];
    while remaining > 0 {
        let count = bytes
            .len()
            .min(usize::try_from(remaining).unwrap_or(usize::MAX));
        file.read_exact(&mut bytes[..count])?;
        hash.update(&bytes[..count]);
        remaining -= count as u64;
    }
    Ok(hash.finalize())
}
fn offset(file: &mut File, row: u64) -> Result<u64> {
    file.seek(SeekFrom::Start(
        row.checked_mul(8).ok_or(StorageError::Overflow)?,
    ))?;
    let mut bytes = [0u8; 8];
    file.read_exact(&mut bytes)?;
    Ok(u64::from_le_bytes(bytes))
}
pub(crate) fn validate_prefix(
    directory: &Path,
    metadata: &SegmentMetadata,
    max_id: usize,
) -> Result<()> {
    metadata.validate()?;
    if metadata.index_checksums.is_some() {
        verify_indexes(directory, metadata)?;
    }
    for (name, bytes) in metadata.file_lengths() {
        let actual = filesystem::open_regular(&directory.join(name))?
            .metadata()?
            .len();
        if actual < bytes || (metadata.state == "sealed" && actual != bytes) {
            return Err(StorageError::Corrupt("committed file truncated"));
        }
    }
    let mut reader = RawColumnReader::open_committed(directory, metadata, max_id)?;
    let mut time = filesystem::open_regular(&directory.join("time.idx"))?;
    let mut integrity = filesystem::open_regular(&directory.join("integrity.idx"))?;
    let mut row = 0u64;
    let mut previous_ts = None;
    let mut extrema: Option<(i64, i64)> = None;
    for _ in 0..metadata.committed_blocks {
        let mut bytes = [0u8; 32];
        time.read_exact(&mut bytes)?;
        let block = TimeBlock::decode(bytes)?;
        let end = row
            .checked_add(u64::from(block.count))
            .ok_or(StorageError::Overflow)?;
        if block.start != row || block.count > metadata.block_rows || end > metadata.committed_rows
        {
            return Err(StorageError::Corrupt(
                "index blocks do not cover the committed prefix",
            ));
        }
        let mut min = i64::MAX;
        let mut max = i64::MIN;
        for _ in row..end {
            let trade = reader
                .next_trade()?
                .ok_or(StorageError::Corrupt("missing committed row"))?;
            if metadata.sorted && previous_ts.is_some_and(|ts| ts > trade.exchange_ts().0) {
                return Err(StorageError::Corrupt("sealed timestamp order is invalid"));
            }
            previous_ts = Some(trade.exchange_ts().0);
            min = min.min(trade.exchange_ts().0);
            max = max.max(trade.exchange_ts().0);
        }
        if (min, max) != (block.min, block.max) {
            return Err(StorageError::Corrupt("time index extrema mismatch"));
        }
        extrema = Some(extrema.map_or((min, max), |(a, b)| (a.min(min), b.max(max))));
        integrity.read_exact(&mut bytes)?;
        if bytes[28..] != [0; 4] {
            return Err(StorageError::Corrupt(
                "integrity reserved bytes are nonzero",
            ));
        }
        let mut offsets = filesystem::open_regular(&directory.join("trade_id.offsets"))?;
        let payload_start = offset(&mut offsets, row)?;
        let payload_end = offset(&mut offsets, end)?;
        drop(offsets);
        let payload_length = payload_end
            .checked_sub(payload_start)
            .ok_or(StorageError::Overflow)?;
        for (number, name, start, length, prefix) in [
            (
                0,
                "exchange_ts.col",
                row * 8,
                u64::from(block.count) * 8,
                metadata.columns["exchange_ts"].data_bytes,
            ),
            (
                1,
                "receive_ts.col",
                row * 8,
                u64::from(block.count) * 8,
                metadata.columns["receive_ts"].data_bytes,
            ),
            (
                2,
                "price.col",
                row * 8,
                u64::from(block.count) * 8,
                metadata.columns["price"].data_bytes,
            ),
            (
                3,
                "quantity.col",
                row * 8,
                u64::from(block.count) * 8,
                metadata.columns["quantity"].data_bytes,
            ),
            (
                4,
                "side.col",
                row,
                u64::from(block.count),
                metadata.columns["side"].data_bytes,
            ),
            (
                5,
                "trade_id.col",
                payload_start,
                payload_length,
                metadata.columns["trade_id"].data_bytes,
            ),
            (
                6,
                "trade_id.offsets",
                row * 8,
                (u64::from(block.count) + 1) * 8,
                metadata.trade_id_offsets.data_bytes,
            ),
        ] {
            let actual = crc_range(&directory.join(name), start, length, prefix)?;
            if bytes[number * 4..number * 4 + 4] != actual.to_le_bytes() {
                return Err(StorageError::Corrupt("committed block checksum mismatch"));
            }
        }
        row = end;
    }
    if row != metadata.committed_rows
        || extrema.map(|e| e.0) != metadata.min_exchange_ts
        || extrema.map(|e| e.1) != metadata.max_exchange_ts
    {
        return Err(StorageError::Corrupt(
            "committed row count or segment extrema mismatch",
        ));
    }
    Ok(())
}
pub(crate) fn index_checksums(
    directory: &Path,
    metadata: &SegmentMetadata,
) -> Result<crate::segment::IndexChecksums> {
    Ok(crate::segment::IndexChecksums {
        time: crc_range(
            &directory.join("time.idx"),
            0,
            metadata.indexes["time"].data_bytes,
            metadata.indexes["time"].data_bytes,
        )?,
        compression: if metadata.codec == "zstd" {
            Some(crc_range(
                &directory.join("compression.idx"),
                0,
                metadata.indexes["compression"].data_bytes,
                metadata.indexes["compression"].data_bytes,
            )?)
        } else {
            None
        },
        integrity: crc_range(
            &directory.join("integrity.idx"),
            0,
            metadata.indexes["integrity"].data_bytes,
            metadata.indexes["integrity"].data_bytes,
        )?,
    })
}
pub(crate) fn verify_indexes(directory: &Path, metadata: &SegmentMetadata) -> Result<()> {
    if metadata.index_checksums != Some(index_checksums(directory, metadata)?) {
        return Err(StorageError::Corrupt("index metadata checksum mismatch"));
    }
    Ok(())
}
pub(crate) fn recover(directory: &Path, metadata: &SegmentMetadata, max_id: usize) -> Result<()> {
    validate_prefix(directory, metadata, max_id)?;
    // Sealed generations are immutable: never open them for write or truncate.
    if metadata.state == "sealed" {
        return Ok(());
    }
    // All checks precede the first mutation of this generation.
    for (name, size) in metadata.file_lengths() {
        let path = directory.join(name);
        let file = OpenOptions::new().write(true).open(path)?;
        if file.metadata()?.len() > size {
            file.set_len(size)?;
            file.sync_all()?;
        }
    }
    let temporary = directory.join("segment.meta.tmp");
    match fs::symlink_metadata(&temporary) {
        Ok(meta) if meta.file_type().is_file() => {
            fs::remove_file(temporary)?;
            filesystem::sync_directory(directory)?;
        }
        Ok(_) => {
            return Err(StorageError::Corrupt(
                "metadata temporary path is not a regular file",
            ));
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
        Err(e) => return Err(e.into()),
    }
    Ok(())
}
pub(crate) fn startup(
    registry: &Registry,
    max_id: usize,
    budget: &std::sync::Arc<crate::memory::MemoryBudget>,
) -> Result<()> {
    visit(registry, &mut |_, _, _, directory, metadata| {
        if metadata.codec == "zstd" {
            crate::compression::validate(&directory, &metadata, max_id, budget)?;
        } else {
            recover(&directory, &metadata, max_id)?;
        }
        let current_tmp = directory
            .parent()
            .ok_or(StorageError::Corrupt("generation lacks segment"))?
            .join("CURRENT.tmp");
        match fs::symlink_metadata(&current_tmp) {
            Ok(meta) if meta.file_type().is_file() => {
                fs::remove_file(&current_tmp)?;
                filesystem::sync_directory(current_tmp.parent().ok_or(StorageError::Overflow)?)?;
            }
            Ok(_) => {
                return Err(StorageError::Corrupt(
                    "CURRENT temporary is not a regular file",
                ));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            Err(error) => return Err(error.into()),
        }
        if metadata.state == "sealed" {
            let segment = directory
                .parent()
                .ok_or(StorageError::Corrupt("generation lacks segment"))?;
            for entry in fs::read_dir(segment)? {
                let entry = entry?;
                let name = entry.file_name();
                let name = name
                    .to_str()
                    .ok_or(StorageError::Corrupt("invalid generation name"))?;
                if name.ends_with(".tmp") || matches!(name, "CURRENT") {
                    continue;
                }
                let number = sequence(
                    name.strip_prefix("gen_")
                        .ok_or(StorageError::Corrupt("unknown generation entry"))?,
                )?;
                if number < metadata.generation {
                    filesystem::directory(&entry.path())?;
                    filesystem::remove_generation(&entry.path())?;
                }
            }
            filesystem::sync_directory(segment)?;
        }
        Ok(())
    })
}

pub(crate) fn visit(
    registry: &Registry,
    visitor: &mut impl FnMut(
        market_types::InstrumentId,
        crate::partition::Partition,
        u64,
        PathBuf,
        SegmentMetadata,
    ) -> Result<()>,
) -> Result<()> {
    for instrument in fs::read_dir(registry.layout_path())? {
        let instrument = instrument?;
        let name = instrument.file_name();
        let name = name
            .to_str()
            .ok_or(StorageError::Corrupt("invalid instrument name"))?;
        if name == "layout.toml" || name.ends_with(".tmp") {
            continue;
        }
        let id = name.parse()?;
        registry.instrument_metadata(id)?;
        for partition in fs::read_dir(instrument.path())? {
            let partition = partition?;
            let name = partition.file_name();
            let name = name
                .to_str()
                .ok_or(StorageError::Corrupt("invalid partition name"))?;
            if name == "metadata.toml" || name.ends_with(".tmp") {
                continue;
            }
            let resolved = registry.partition_resolver().parse(name)?;
            filesystem::directory(&partition.path())?;
            let mut active = false;
            for segment in fs::read_dir(partition.path())? {
                let segment = segment?;
                let name = segment.file_name();
                let name = name
                    .to_str()
                    .ok_or(StorageError::Corrupt("invalid segment name"))?;
                if name.ends_with(".tmp") {
                    continue;
                }
                let number = sequence(name)?;
                filesystem::directory(&segment.path())?;
                if crate::retention::is_retired(&segment.path())? {
                    crate::retention::cleanup(&segment.path())?;
                    continue;
                }
                if let Some((directory, metadata)) = selected(&segment.path())? {
                    if metadata.state == "active" {
                        if active {
                            return Err(StorageError::Corrupt(
                                "multiple active segments in one partition",
                            ));
                        }
                        active = true;
                    }
                    if metadata
                        .min_exchange_ts
                        .is_some_and(|min| min < resolved.start().0)
                        || metadata
                            .max_exchange_ts
                            .is_some_and(|max| max >= resolved.end().0)
                    {
                        return Err(StorageError::Corrupt(
                            "segment timestamps outside partition",
                        ));
                    }
                    visitor(id, resolved.clone(), number, directory, metadata)?;
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn numeric_names_reject_traversal_aliases_zero_and_overflow() {
        assert_eq!(sequence("000001").unwrap(), 1);
        for name in [
            "1",
            "000000",
            "0000001",
            "../001",
            "-00001",
            "99999999999999999999999999999",
        ] {
            assert!(sequence(name).is_err());
        }
    }
    #[test]
    fn invalid_current_never_selects_the_highest_generation() {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join("gen_000001")).unwrap();
        for value in [
            "../gen_000001",
            "gen_000000",
            "gen_000001\nextra",
            "gen_000001.tmp",
            "",
        ] {
            fs::write(root.path().join("CURRENT"), value).unwrap();
            assert!(selected(root.path()).is_err());
        }
        fs::remove_file(root.path().join("CURRENT")).unwrap();
        assert!(selected(root.path()).is_err());
    }
}
