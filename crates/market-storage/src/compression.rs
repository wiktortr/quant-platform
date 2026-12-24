//! Version-one independent column/block Zstd frames. No custom data-file headers.
use crate::{
    Result, StorageError, filesystem,
    index::TimeBlock,
    memory::{MemoryBudget, Reservation},
    recovery,
    resources::{ColumnRead, Resources},
    segment::{FileDescriptor, SegmentMetadata},
};
use std::{
    fs::{self, File},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
};
pub(crate) const COLUMN_NAMES: [&str; 6] = [
    "exchange_ts",
    "receive_ts",
    "price",
    "quantity",
    "side",
    "trade_id",
];
const CODEC_WORKSPACE: usize = 4 * 1_048_576;
const DECODER_WORKSPACE: usize = 1_048_576;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Entry {
    pub column: u8,
    pub block: u32,
    pub offset: u64,
    pub encoded: u32,
    pub decoded: u32,
    pub checksum: u32,
}
impl Entry {
    pub(crate) fn encode(self) -> [u8; 32] {
        let mut b = [0; 32];
        b[0] = self.column;
        b[1] = 1;
        b[4..8].copy_from_slice(&self.block.to_le_bytes());
        b[8..16].copy_from_slice(&self.offset.to_le_bytes());
        b[16..20].copy_from_slice(&self.encoded.to_le_bytes());
        b[20..24].copy_from_slice(&self.decoded.to_le_bytes());
        b[24..28].copy_from_slice(&self.checksum.to_le_bytes());
        b
    }
    pub(crate) fn decode(b: [u8; 32]) -> Result<Self> {
        if b[0] > 5 || b[1] != 1 || b[2..4] != [0; 2] || b[28..] != [0; 4] {
            return Err(StorageError::Corrupt("invalid compression entry"));
        }
        let u32at = |n| -> Result<u32> {
            Ok(u32::from_le_bytes(
                b[n..n + 4].try_into().map_err(|_| StorageError::Overflow)?,
            ))
        };
        let e = Self {
            column: b[0],
            block: u32at(4)?,
            offset: u64::from_le_bytes(b[8..16].try_into().map_err(|_| StorageError::Overflow)?),
            encoded: u32at(16)?,
            decoded: u32at(20)?,
            checksum: u32at(24)?,
        };
        if e.encoded == 0 || e.decoded == 0 {
            return Err(StorageError::Corrupt("empty compressed frame"));
        }
        Ok(e)
    }
}
fn allocated(n: usize) -> Result<Vec<u8>> {
    let mut b = Vec::new();
    b.try_reserve_exact(n)
        .map_err(|_| StorageError::Allocation)?;
    b.resize(n, 0);
    Ok(b)
}
fn raw_offset(file: &mut File, row: u64) -> Result<u64> {
    file.seek(SeekFrom::Start(
        row.checked_mul(8).ok_or(StorageError::Overflow)?,
    ))?;
    let mut b = [0; 8];
    file.read_exact(&mut b)?;
    Ok(u64::from_le_bytes(b))
}
pub(crate) fn block_bound(metadata: &SegmentMetadata, max_id: usize) -> Result<usize> {
    usize::try_from(metadata.block_rows)
        .map_err(|_| StorageError::Overflow)?
        .checked_mul(max_id.max(8))
        .ok_or(StorageError::Overflow)
}
pub(crate) fn workspace(metadata: &SegmentMetadata, max_id: usize) -> Result<usize> {
    let bound = block_bound(metadata, max_id)?;
    bound
        .checked_mul(4)
        .and_then(|n| n.checked_add(CODEC_WORKSPACE))
        .ok_or(StorageError::Overflow)
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Boundary {
    AfterColumn,
    BeforeRename,
    BeforeCurrent,
    AfterCurrent,
    BeforeCatalog,
}
pub(crate) fn next_generation(segment: &Path, current: u64) -> Result<u64> {
    let mut max = current;
    for entry in fs::read_dir(segment)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name
            .to_str()
            .ok_or(StorageError::Corrupt("invalid generation name"))?;
        if matches!(name, "CURRENT" | "CURRENT.tmp" | "RETIRED" | "RETIRED.tmp") {
            continue;
        }
        let name = name.strip_suffix(".tmp").unwrap_or(name);
        max = max.max(recovery::sequence(
            name.strip_prefix("gen_")
                .ok_or(StorageError::Corrupt("unknown generation entry"))?,
        )?);
    }
    max.checked_add(1).ok_or(StorageError::Overflow)
}
/// Build and validate only. Publication remains serialized by the writer owner.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build(
    source: &Path,
    metadata: &SegmentMetadata,
    max_id: usize,
    level: u64,
    budget: &Arc<MemoryBudget>,
    headroom: u64,
    memory: Reservation,
    fault: &mut impl FnMut(Boundary) -> Result<()>,
) -> Result<(PathBuf, SegmentMetadata)> {
    metadata.validate()?;
    if metadata.committed_blocks > u64::from(u32::MAX)
        || metadata.state != "sealed"
        || metadata.codec != "none"
        || !(1..=22).contains(&level)
    {
        return Err(StorageError::Invalid(
            "compression requires raw sealed source",
        ));
    }
    let validation_budget = MemoryBudget::new(workspace(metadata, max_id)?);
    recovery::validate_prefix(source, metadata, max_id)?;
    let planned = metadata
        .physical_bytes()?
        .checked_mul(2)
        .and_then(|n| n.checked_add(metadata.committed_blocks.checked_mul(6 * 128)?))
        .and_then(|n| n.checked_add(1_048_576))
        .ok_or(StorageError::Overflow)?;
    if fs2::available_space(source)?
        .checked_sub(planned)
        .is_none_or(|n| n < headroom)
    {
        return Err(StorageError::Limit("insufficient compression disk space"));
    }
    let _disk = budget.reserve_disk(fs2::available_space(source)?, planned, headroom)?;
    let segment = source.parent().ok_or(StorageError::Overflow)?;
    let generation = next_generation(segment, metadata.generation)?;
    let stage = segment.join(format!("gen_{generation:06}.tmp"));
    fs::create_dir(&stage)?;
    let mut out = metadata.clone();
    out.generation = generation;
    out.codec = "zstd".into();
    out.compression_level = Some(level);
    let mut index = File::create_new(stage.join("compression.idx"))?;
    let mut compressor =
        zstd::bulk::Compressor::new(i32::try_from(level).map_err(|_| StorageError::Overflow)?)?;
    // Explicit limits bound native codec tables/window regardless of configured level.
    for parameter in [
        zstd::zstd_safe::CParameter::WindowLog(16),
        zstd::zstd_safe::CParameter::HashLog(12),
        zstd::zstd_safe::CParameter::ChainLog(12),
        zstd::zstd_safe::CParameter::SearchLog(4),
    ] {
        compressor.set_parameter(parameter)?;
    }
    for (column, name) in COLUMN_NAMES.iter().enumerate() {
        let mut input = filesystem::open_regular(&source.join(format!("{name}.col")))?;
        let mut output = File::create_new(stage.join(format!("{name}.col.zst")))?;
        let mut time = filesystem::open_regular(&source.join("time.idx"))?;
        let mut offsets = filesystem::open_regular(&source.join("trade_id.offsets"))?;
        let mut position = 0u64;
        for number in 0..metadata.committed_blocks {
            let mut b = [0; 32];
            time.read_exact(&mut b)?;
            let block = TimeBlock::decode(b)?;
            let end = block
                .start
                .checked_add(u64::from(block.count))
                .ok_or(StorageError::Overflow)?;
            let (start, length) = if column == 5 {
                let a = raw_offset(&mut offsets, block.start)?;
                let z = raw_offset(&mut offsets, end)?;
                (a, z.checked_sub(a).ok_or(StorageError::Overflow)?)
            } else {
                let width = if column == 4 { 1 } else { 8 };
                (
                    block
                        .start
                        .checked_mul(width)
                        .ok_or(StorageError::Overflow)?,
                    u64::from(block.count) * width,
                )
            };
            let length = usize::try_from(length).map_err(|_| StorageError::Overflow)?;
            if length > block_bound(metadata, max_id)? {
                return Err(StorageError::Corrupt("raw block exceeds bound"));
            }
            let mut raw = allocated(length)?;
            input.seek(SeekFrom::Start(start))?;
            input.read_exact(&mut raw)?;
            let mut encoded = allocated(zstd::zstd_safe::compress_bound(length))?;
            let size = compressor.compress_to_buffer(&raw, &mut encoded[..])?;
            encoded.truncate(size);
            output.write_all(&encoded)?;
            let entry = Entry {
                column: column as u8,
                block: u32::try_from(number).map_err(|_| StorageError::Overflow)?,
                offset: position,
                encoded: u32::try_from(size).map_err(|_| StorageError::Overflow)?,
                decoded: u32::try_from(length).map_err(|_| StorageError::Overflow)?,
                checksum: crc32fast::hash(&encoded),
            };
            index.write_all(&entry.encode())?;
            position = position
                .checked_add(size as u64)
                .ok_or(StorageError::Overflow)?;
        }
        output.sync_all()?;
        out.columns
            .get_mut(*name)
            .ok_or(StorageError::Overflow)?
            .data_bytes = position;
        fault(Boundary::AfterColumn)?;
    }
    index.sync_all()?;
    drop(index);
    drop(compressor);
    for name in ["trade_id.offsets", "time.idx", "integrity.idx"]
        .into_iter()
        .chain(crate::execution::FILES)
    {
        fs::copy(source.join(name), stage.join(name))?;
    }
    let bytes = out
        .committed_blocks
        .checked_mul(6 * 32)
        .ok_or(StorageError::Overflow)?;
    out.indexes.insert(
        "compression".into(),
        FileDescriptor {
            data_bytes: bytes,
            original_bytes: bytes,
        },
    );
    out.index_checksums = Some(recovery::index_checksums(&stage, &out)?);
    out.write_new(&stage)?;
    validate(&stage, &out, max_id, &validation_budget)?;
    drop(memory);
    for entry in fs::read_dir(&stage)? {
        filesystem::open_regular(&entry?.path())?.sync_all()?;
    }
    filesystem::sync_directory(&stage)?;
    fault(Boundary::BeforeRename)?;
    let directory = segment.join(format!("gen_{generation:06}"));
    fs::rename(stage, &directory)?;
    filesystem::sync_directory(segment)?;
    Ok((directory, out))
}
pub(crate) fn publish(
    directory: &Path,
    fault: &mut impl FnMut(Boundary) -> Result<()>,
) -> Result<()> {
    let segment = directory.parent().ok_or(StorageError::Overflow)?;
    if crate::retention::is_retired(segment)? {
        return Err(StorageError::Invalid("segment retired during compression"));
    }
    fault(Boundary::BeforeCurrent)?;
    let mut current = File::create_new(segment.join("CURRENT.tmp"))?;
    writeln!(
        current,
        "{}",
        directory
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or(StorageError::Overflow)?
    )?;
    current.sync_all()?;
    drop(current);
    fs::rename(segment.join("CURRENT.tmp"), segment.join("CURRENT"))?;
    filesystem::sync_directory(segment)?;
    fault(Boundary::AfterCurrent)?;
    fault(Boundary::BeforeCatalog)
}

/// One decoded frame is cached. All metadata is scanned with fixed-size records.
pub(crate) struct FrameReader {
    data: Box<ColumnRead>,
    index: Box<ColumnRead>,
    column: u8,
    blocks: u64,
    logical: u64,
    limit: usize,
    budget: Arc<MemoryBudget>,
    cached: Option<(u64, u64, Vec<u8>, Reservation)>,
}
impl FrameReader {
    pub(crate) fn mapped_opens(&self) -> u64 {
        self.data.mapped_opens() + self.index.mapped_opens()
    }

    pub(crate) fn open(
        data: ColumnRead,
        mut index: ColumnRead,
        column: u8,
        metadata: &SegmentMetadata,
        limit: usize,
        budget: Arc<MemoryBudget>,
    ) -> Result<Self> {
        let expected = metadata
            .index_checksums
            .and_then(|c| c.compression)
            .ok_or(StorageError::Corrupt("missing compression checksum"))?;
        if index.crc(0, metadata.indexes["compression"].data_bytes)? != expected {
            return Err(StorageError::Corrupt("compression index checksum mismatch"));
        }
        let mut encoded = 0u64;
        let mut decoded = 0u64;
        for number in 0..metadata.committed_blocks {
            let e = Self::entry(&mut index, column, metadata.committed_blocks, number)?;
            if e.offset != encoded
                || e.decoded as usize > limit
                || e.encoded as usize > zstd::zstd_safe::compress_bound(e.decoded as usize)
            {
                return Err(StorageError::Corrupt("invalid frame coverage or size"));
            }
            encoded = encoded
                .checked_add(u64::from(e.encoded))
                .ok_or(StorageError::Overflow)?;
            decoded = decoded
                .checked_add(u64::from(e.decoded))
                .ok_or(StorageError::Overflow)?;
        }
        let descriptor = &metadata.columns[COLUMN_NAMES[column as usize]];
        if encoded != descriptor.data_bytes || decoded != descriptor.original_bytes {
            return Err(StorageError::Corrupt(
                "frame coverage differs from metadata",
            ));
        }
        Ok(Self {
            data: Box::new(data),
            index: Box::new(index),
            column,
            blocks: metadata.committed_blocks,
            logical: decoded,
            limit,
            budget,
            cached: None,
        })
    }
    fn entry(index: &mut ColumnRead, column: u8, blocks: u64, number: u64) -> Result<Entry> {
        let pos = u64::from(column)
            .checked_mul(blocks)
            .and_then(|n| n.checked_add(number))
            .and_then(|n| n.checked_mul(32))
            .ok_or(StorageError::Overflow)?;
        let mut b = [0; 32];
        index.read(pos, &mut b)?;
        let entry = Entry::decode(b)?;
        if entry.column != column || u64::from(entry.block) != number {
            return Err(StorageError::Corrupt("compression entry ordering mismatch"));
        }
        Ok(entry)
    }
    pub(crate) fn read(&mut self, start: u64, output: &mut [u8]) -> Result<()> {
        let end = start
            .checked_add(output.len() as u64)
            .filter(|n| *n <= self.logical)
            .ok_or(StorageError::Corrupt("decoded read outside prefix"))?;
        // A verified decoded frame already has a trusted logical range. Reusing
        // that range avoids scanning compression.idx again for every small read.
        if let Some((_, base, raw, _)) = &self.cached
            && start >= *base
            && base
                .checked_add(raw.len() as u64)
                .is_some_and(|last| end <= last)
        {
            let a = usize::try_from(start - *base).map_err(|_| StorageError::Overflow)?;
            let b = a.checked_add(output.len()).ok_or(StorageError::Overflow)?;
            output.copy_from_slice(
                raw.get(a..b)
                    .ok_or(StorageError::Corrupt("decoded cached range"))?,
            );
            return Ok(());
        }
        let mut base = 0u64;
        let mut copied = 0usize;
        for number in 0..self.blocks {
            let entry = Self::entry(&mut self.index, self.column, self.blocks, number)?;
            let next = base
                .checked_add(u64::from(entry.decoded))
                .ok_or(StorageError::Overflow)?;
            if base < end && next > start {
                if self.cached.as_ref().is_none_or(|(n, _, _, _)| *n != number) {
                    self.cached = None;
                    if entry.decoded as usize > self.limit {
                        return Err(StorageError::Limit("decoded block exceeds limit"));
                    }
                    let amount = (entry.encoded as usize)
                        .checked_add(entry.decoded as usize)
                        .and_then(|n| n.checked_add(DECODER_WORKSPACE))
                        .ok_or(StorageError::Overflow)?;
                    let permit = self.budget.reserve(amount)?;
                    let mut frame = allocated(entry.encoded as usize)?;
                    self.data.read(entry.offset, &mut frame)?;
                    if crc32fast::hash(&frame) != entry.checksum {
                        return Err(StorageError::Corrupt("compressed frame checksum mismatch"));
                    }
                    if zstd::zstd_safe::find_frame_compressed_size(&frame)
                        .map_err(|_| StorageError::Corrupt("invalid Zstd frame"))?
                        != frame.len()
                    {
                        return Err(StorageError::Corrupt("extra data in independent frame"));
                    }
                    let mut raw = allocated(entry.decoded as usize)?;
                    let mut decoder = zstd::bulk::Decompressor::new()?;
                    decoder.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(16))?;
                    if decoder.decompress_to_buffer(&frame, &mut raw[..])? != raw.len() {
                        return Err(StorageError::Corrupt("decoded frame length mismatch"));
                    }
                    self.cached = Some((number, base, raw, permit));
                }
                let a = start.max(base) - base;
                let b = end.min(next) - base;
                let raw = &self.cached.as_ref().ok_or(StorageError::Overflow)?.2;
                let part = raw
                    .get(a as usize..b as usize)
                    .ok_or(StorageError::Corrupt("decoded frame range"))?;
                output[copied..copied + part.len()].copy_from_slice(part);
                copied += part.len();
            }
            base = next;
            if base >= end {
                break;
            }
        }
        if copied != output.len() {
            return Err(StorageError::Corrupt("incomplete decoded read"));
        }
        Ok(())
    }
}

pub(crate) fn validate(
    directory: &Path,
    metadata: &SegmentMetadata,
    max_id: usize,
    budget: &Arc<MemoryBudget>,
) -> Result<()> {
    metadata.validate()?;
    recovery::verify_indexes(directory, metadata)?;
    for (name, size) in metadata.file_lengths() {
        if filesystem::open_regular(&directory.join(name))?
            .metadata()?
            .len()
            != size
        {
            return Err(StorageError::Corrupt("compressed file length mismatch"));
        }
    }
    let resources = Resources::with_budget(64, 1, Arc::clone(budget), false, 16);
    let owner = Arc::new(File::open(directory)?);
    let mut time = filesystem::open_regular(&directory.join("time.idx"))?;
    let mut integrity = filesystem::open_regular(&directory.join("integrity.idx"))?;
    let mut offsets = filesystem::open_regular(&directory.join("trade_id.offsets"))?;
    let mut row = 0u64;
    let mut previous = None;
    let mut extrema: Option<(i64, i64)> = None;
    for block_number in 0..metadata.committed_blocks {
        let mut b = [0; 32];
        time.read_exact(&mut b)?;
        let block = TimeBlock::decode(b)?;
        integrity.read_exact(&mut b)?;
        let end = block
            .start
            .checked_add(u64::from(block.count))
            .ok_or(StorageError::Overflow)?;
        if block.start != row
            || block.count > metadata.block_rows
            || end > metadata.committed_rows
            || b[28..] != [0; 4]
        {
            return Err(StorageError::Corrupt("compressed block coverage"));
        }
        let payload_start = raw_offset(&mut offsets, row)?;
        let payload_end = raw_offset(&mut offsets, end)?;
        if row == 0 && payload_start != 0
            || payload_end > metadata.columns["trade_id"].original_bytes
        {
            return Err(StorageError::Corrupt("compressed offsets outside payload"));
        }
        let mut min = i64::MAX;
        let mut max = i64::MIN;
        for (column, name) in COLUMN_NAMES.iter().enumerate() {
            let mut reader = resources.logical(
                directory,
                metadata,
                &format!("{name}.col"),
                metadata.columns[*name].original_bytes,
                Arc::clone(&owner),
                Arc::new(()),
                block_bound(metadata, max_id)?,
            )?;
            let (start, len) = if column == 5 {
                (
                    payload_start,
                    payload_end
                        .checked_sub(payload_start)
                        .ok_or(StorageError::Overflow)?,
                )
            } else {
                let width = if column == 4 { 1 } else { 8 };
                (
                    row.checked_mul(width).ok_or(StorageError::Overflow)?,
                    u64::from(block.count) * width,
                )
            };
            let mut compression_index =
                filesystem::open_regular(&directory.join("compression.idx"))?;
            compression_index.seek(SeekFrom::Start(
                (column as u64)
                    .checked_mul(metadata.committed_blocks)
                    .and_then(|n| n.checked_add(block_number))
                    .and_then(|n| n.checked_mul(32))
                    .ok_or(StorageError::Overflow)?,
            ))?;
            let mut entry_bytes = [0; 32];
            compression_index.read_exact(&mut entry_bytes)?;
            let entry = Entry::decode(entry_bytes)?;
            if u64::from(entry.decoded) != len {
                return Err(StorageError::Corrupt(
                    "compressed frame does not preserve logical block boundary",
                ));
            }
            drop(compression_index);
            let expected = u32::from_le_bytes(
                b[column * 4..column * 4 + 4]
                    .try_into()
                    .map_err(|_| StorageError::Overflow)?,
            );
            if reader.crc(start, len)? != expected {
                return Err(StorageError::Corrupt("decoded integrity checksum mismatch"));
            }
            for i in row..end {
                if column == 5 {
                    let a = raw_offset(&mut offsets, i)?;
                    let z = raw_offset(&mut offsets, i + 1)?;
                    let n = z
                        .checked_sub(a)
                        .filter(|n| *n > 0 && *n <= max_id as u64 && z <= payload_end)
                        .ok_or(StorageError::Corrupt("decoded ID offsets"))?;
                    let mut value = allocated(n as usize)?;
                    reader.read(a, &mut value)?;
                    std::str::from_utf8(&value)
                        .map_err(|_| StorageError::Corrupt("decoded ID UTF8"))?;
                } else {
                    let width = if column == 4 { 1 } else { 8 };
                    let mut value = [0; 8];
                    reader.read(i * width, &mut value[..width as usize])?;
                    let number = i64::from_le_bytes(value);
                    if column == 0 {
                        if previous.is_some_and(|p| p > number) {
                            return Err(StorageError::Corrupt("compressed order mismatch"));
                        }
                        previous = Some(number);
                        min = min.min(number);
                        max = max.max(number);
                    }
                    if column == 3 && number <= 0 {
                        return Err(StorageError::Corrupt("decoded quantity"));
                    }
                    if column == 4 {
                        market_types::TradeSide::try_from(value[0])?;
                    }
                }
            }
        }
        let offset_crc = recovery::crc_range(
            &directory.join("trade_id.offsets"),
            row * 8,
            (u64::from(block.count) + 1) * 8,
            metadata.trade_id_offsets.data_bytes,
        )?;
        if b[24..28] != offset_crc.to_le_bytes() || (min, max) != (block.min, block.max) {
            return Err(StorageError::Corrupt("decoded block offsets/extrema"));
        }
        extrema = Some(extrema.map_or((min, max), |(a, b)| (a.min(min), b.max(max))));
        row = end;
    }
    if row != metadata.committed_rows
        || extrema.map(|e| e.0) != metadata.min_exchange_ts
        || extrema.map(|e| e.1) != metadata.max_exchange_ts
    {
        return Err(StorageError::Corrupt("decoded segment coverage"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{active::ActiveSegment, buffer::ColumnBuffer, sealing};
    use market_types::{FixedPoint, Timestamp, Trade, TradeSide};
    fn fixture() -> (tempfile::TempDir, PathBuf, SegmentMetadata) {
        let root = tempfile::tempdir().unwrap();
        let stage = root.path().join("000001/gen_000001.tmp");
        fs::create_dir_all(&stage).unwrap();
        let mut buffer = ColumnBuffer::new(4, 4096, 256).unwrap();
        crate::column::write_raw_columns(&stage, &buffer).unwrap();
        for name in ["time.idx", "integrity.idx"] {
            File::create_new(stage.join(name)).unwrap();
        }
        let one = std::num::NonZeroU64::new(1).unwrap();
        let metadata = SegmentMetadata::empty(one, 0, 2).unwrap();
        metadata.write_new(&stage).unwrap();
        let mut active = ActiveSegment {
            directory: stage,
            metadata,
            failed: false,
        };
        for (i, ts) in [3, 1, 1, 2].into_iter().enumerate() {
            buffer
                .push(
                    &Trade::new(
                        Timestamp(ts),
                        Timestamp(i as i64),
                        FixedPoint(i64::MIN + i as i64),
                        FixedPoint(i64::MAX),
                        TradeSide::Unknown,
                        format!("ą-{i}"),
                        256,
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        active.flush(&mut buffer, false).unwrap();
        active.stop_assigning().unwrap();
        let budget = MemoryBudget::new(32 * 1_048_576);
        let (directory, metadata) = sealing::seal(
            &active.directory,
            &active.metadata,
            256,
            2,
            (&budget, 1_048_576),
            10,
        )
        .unwrap();
        (root, directory, metadata)
    }
    fn compressed(
        source: &Path,
        metadata: &SegmentMetadata,
        budget: &Arc<MemoryBudget>,
    ) -> (PathBuf, SegmentMetadata) {
        build(
            source,
            metadata,
            256,
            1,
            budget,
            1_048_576,
            budget.reserve(workspace(metadata, 256).unwrap()).unwrap(),
            &mut |_| Ok(()),
        )
        .unwrap()
    }
    #[test]
    fn index_record_is_exact_little_endian_and_rejects_bad_tags_reserved_and_empty_sizes() {
        let entry = Entry {
            column: 5,
            block: 0x01020304,
            offset: 0x0102030405060708,
            encoded: 9,
            decoded: 10,
            checksum: 11,
        };
        let b = entry.encode();
        assert_eq!(&b[..8], &[5, 1, 0, 0, 4, 3, 2, 1]);
        assert_eq!(&b[8..16], &[8, 7, 6, 5, 4, 3, 2, 1]);
        assert_eq!(Entry::decode(b).unwrap(), entry);
        for (position, value) in [(0, 6), (1, 0), (2, 1), (3, 1), (28, 1), (31, 1)] {
            let mut b = b;
            b[position] = value;
            assert!(Entry::decode(b).is_err());
        }
        let mut b = b;
        b[16..20].fill(0);
        assert!(Entry::decode(b).is_err());
        let mut b = entry.encode();
        b[20..24].fill(0);
        assert!(Entry::decode(b).is_err());
    }
    #[test]
    fn independent_frames_preserve_bytes_blocks_and_global_offsets() {
        let (_root, source, metadata) = fixture();
        let budget = MemoryBudget::new(32 * 1_048_576);
        let (directory, compressed) = compressed(&source, &metadata, &budget);
        validate(&directory, &compressed, 256, &budget).unwrap();
        assert!(matches!(
            crate::column::RawColumnReader::open_committed(&directory, &compressed, 256),
            Err(StorageError::Invalid(_))
        ));
        assert_eq!(compressed.committed_rows, metadata.committed_rows);
        assert_eq!(compressed.committed_blocks, metadata.committed_blocks);
        for name in ["time.idx", "integrity.idx", "trade_id.offsets"] {
            assert_eq!(
                fs::read(source.join(name)).unwrap(),
                fs::read(directory.join(name)).unwrap()
            );
        }
        let resources = Resources::with_budget(64, 1, Arc::clone(&budget), false, 16);
        let owner = Arc::new(File::open(&directory).unwrap());
        for name in COLUMN_NAMES {
            let expected = fs::read(source.join(format!("{name}.col"))).unwrap();
            let mut reader = resources
                .logical(
                    &directory,
                    &compressed,
                    &format!("{name}.col"),
                    expected.len() as u64,
                    Arc::clone(&owner),
                    Arc::new(()),
                    block_bound(&compressed, 256).unwrap(),
                )
                .unwrap();
            let mut actual = vec![0; expected.len()];
            reader.read(0, &mut actual).unwrap();
            assert_eq!(actual, expected);
            assert!(reader.read(actual.len() as u64, &mut [0]).is_err());
        }
        assert_eq!(budget.used(), 0);
    }
    #[test]
    fn compressed_frame_corruption_truncation_and_index_corruption_fail_explicitly() {
        let (_root, source, metadata) = fixture();
        let budget = MemoryBudget::new(32 * 1_048_576);
        let (directory, compressed) = compressed(&source, &metadata, &budget);
        let path = directory.join("price.col.zst");
        let original = fs::read(&path).unwrap();
        let mut broken = original.clone();
        broken[0] ^= 1;
        fs::write(&path, broken).unwrap();
        assert!(validate(&directory, &compressed, 256, &budget).is_err());
        fs::write(&path, &original[..original.len() - 1]).unwrap();
        assert!(validate(&directory, &compressed, 256, &budget).is_err());
        fs::write(&path, original).unwrap();
        let index = directory.join("compression.idx");
        let mut bytes = fs::read(&index).unwrap();
        bytes[20..24].copy_from_slice(&u32::MAX.to_le_bytes());
        fs::write(&index, bytes).unwrap();
        assert!(validate(&directory, &compressed, 256, &budget).is_err());
        assert_eq!(budget.used(), 0);
    }
    #[test]
    fn invalid_index_coverage_and_oversized_decoded_sizes_rejected_even_with_matching_crc() {
        let (_root, source, metadata) = fixture();
        let budget = MemoryBudget::new(32 * 1_048_576);
        let (directory, mut compressed) = compressed(&source, &metadata, &budget);
        let index = directory.join("compression.idx");
        let original = fs::read(&index).unwrap();
        for (position, value) in [(4, 1u32), (8, 1u32), (20, u32::MAX)] {
            let mut bytes = original.clone();
            bytes[position..position + 4].copy_from_slice(&value.to_le_bytes());
            fs::write(&index, &bytes).unwrap();
            compressed.index_checksums =
                Some(recovery::index_checksums(&directory, &compressed).unwrap());
            assert!(validate(&directory, &compressed, 256, &budget).is_err());
        }
    }
    #[test]
    fn unpublished_build_and_publication_faults_never_select_partial_output() {
        for target in [
            Boundary::AfterColumn,
            Boundary::BeforeRename,
            Boundary::BeforeCurrent,
            Boundary::AfterCurrent,
            Boundary::BeforeCatalog,
        ] {
            let (_root, source, metadata) = fixture();
            let budget = MemoryBudget::new(32 * 1_048_576);
            let segment = source.parent().unwrap();
            // Fixture seals normally; CURRENT is authoritative before every injected failure.
            let mut fault = |b| {
                if b == target {
                    Err(StorageError::Io(std::io::Error::from(
                        std::io::ErrorKind::StorageFull,
                    )))
                } else {
                    Ok(())
                }
            };
            let result = build(
                &source,
                &metadata,
                256,
                1,
                &budget,
                1_048_576,
                budget.reserve(workspace(&metadata, 256).unwrap()).unwrap(),
                &mut fault,
            )
            .and_then(|(directory, _)| publish(&directory, &mut fault));
            assert!(result.is_err());
            let (selected, current) = recovery::selected(segment).unwrap().unwrap();
            if matches!(target, Boundary::AfterCurrent | Boundary::BeforeCatalog) {
                assert_eq!(current.codec, "zstd");
                validate(&selected, &current, 256, &budget).unwrap();
            } else {
                assert_eq!(current.codec, "none");
                recovery::validate_prefix(&selected, &current, 256).unwrap();
            }
            assert_eq!(budget.used(), 0);
        }
    }
    #[test]
    fn codec_memory_is_reserved_before_staging_or_allocating_frames() {
        let (_root, source, metadata) = fixture();
        let budget = MemoryBudget::new(1);
        assert!(budget.reserve(workspace(&metadata, 256).unwrap()).is_err());
        assert!(!source.parent().unwrap().join("gen_000003.tmp").exists());
        let mut metadata = metadata;
        metadata.block_rows = u32::MAX;
        assert!(workspace(&metadata, usize::MAX).is_err());
    }
    #[test]
    fn a_completed_output_cannot_be_published_after_persistent_retirement() {
        let (_root, source, metadata) = fixture();
        let budget = MemoryBudget::new(32 * 1_048_576);
        let (directory, _) = compressed(&source, &metadata, &budget);
        let segment = source.parent().unwrap();
        let current = fs::read(segment.join("CURRENT")).unwrap();
        crate::retention::retire(segment, &mut |_| Ok(())).unwrap();
        assert!(matches!(
            publish(&directory, &mut |_| Ok(())),
            Err(StorageError::Invalid(_))
        ));
        assert_eq!(fs::read(segment.join("CURRENT")).unwrap(), current);
    }
    #[test]
    fn verified_frame_cache_serves_in_frame_reads_without_index_io_and_checks_boundaries() {
        let (_root, source, metadata) = fixture();
        let budget = MemoryBudget::new(32 * 1_048_576);
        let (directory, compressed) = compressed(&source, &metadata, &budget);
        let resources = Resources::with_budget(64, 1, Arc::clone(&budget), false, 16);
        let owner = Arc::new(File::open(&directory).unwrap());
        let mut column = resources
            .logical(
                &directory,
                &compressed,
                "exchange_ts.col",
                32,
                owner,
                Arc::new(()),
                block_bound(&compressed, 256).unwrap(),
            )
            .unwrap();
        let ColumnRead::Compressed(reader) = &mut column else {
            panic!("expected compressed reader")
        };
        let mut first = [0; 8];
        reader.read(0, &mut first).unwrap();
        assert_eq!(i64::from_le_bytes(first), 1);
        // Make further index access fail: same-frame trusted bytes must still be
        // readable, while crossing into another frame must attempt validated I/O.
        if let ColumnRead::Positional { prefix, .. } = &mut *reader.index {
            *prefix = 0;
        } else {
            panic!("expected positional index");
        }
        let mut second = [0; 8];
        reader.read(8, &mut second).unwrap();
        assert_eq!(first, second);
        assert!(reader.read(16, &mut second).is_err());
        assert!(reader.read(32, &mut second).is_err());
        drop(column);
        assert_eq!(budget.used(), 0);
    }
}
