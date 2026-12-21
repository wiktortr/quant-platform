//! Bounded stable external sort. Scratch runs never become live generations.
use crate::{
    Result, StorageError,
    active::ActiveSegment,
    buffer::ColumnBuffer,
    column::{RawColumnReader, write_raw_columns},
    filesystem,
    memory::MemoryBudget,
    recovery,
    segment::SegmentMetadata,
};
use market_types::Trade;
use std::{
    fs::{self, File},
    io::Write,
    mem::size_of,
    num::NonZeroU64,
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Boundary {
    AfterRuns,
    BeforeRename,
    BeforeCurrent,
    AfterCurrent,
    BeforeCatalog,
}
pub(crate) fn workspace_per_row(max_id: usize) -> Result<usize> {
    max_id
        .checked_add(size_of::<Trade>() + 64)
        .and_then(|n| n.checked_mul(4))
        .ok_or(StorageError::Overflow)
}
pub(crate) fn run_capacity(
    maintenance: &MemoryBudget,
    max_id: usize,
    maximum: usize,
) -> Result<usize> {
    let rows = maintenance.available().saturating_sub(65_536) / workspace_per_row(max_id)?;
    if rows == 0 || maximum == 0 {
        return Err(StorageError::Limit(
            "no maintenance memory for stable sealing",
        ));
    }
    Ok(rows.min(maximum))
}
fn disk_plan(metadata: &SegmentMetadata, rows: usize) -> Result<u64> {
    if rows == 0 {
        return Err(StorageError::Invalid("zero sort run size"));
    }
    let runs = metadata.committed_rows.div_ceil(rows as u64).max(1);
    // Two coexisting merge passes, worst-case one index record per row, and
    // a conservative metadata/directory/allocation allowance per scratch run.
    metadata
        .physical_bytes()?
        .checked_add(
            metadata
                .committed_rows
                .checked_mul(64)
                .ok_or(StorageError::Overflow)?,
        )
        .and_then(|n| {
            runs.checked_mul(1_048_576)
                .and_then(|overhead| n.checked_add(overhead))
        })
        .and_then(|n| n.checked_mul(2))
        .ok_or(StorageError::Overflow)
}
fn reserve_disk(available: u64, planned: u64, headroom: u64) -> Result<()> {
    if available
        .checked_sub(planned)
        .is_none_or(|remaining| remaining < headroom)
    {
        return Err(StorageError::Limit(
            "insufficient temporary disk space for sealing",
        ));
    }
    Ok(())
}
fn run_path(root: &Path, pass: u64, number: u64) -> PathBuf {
    root.join(format!("p{pass:06}/r{number:06}.tmp"))
}
fn output(
    directory: &Path,
    generation: u64,
    created: i64,
    block_rows: u32,
    buffer: &ColumnBuffer,
) -> Result<ActiveSegment> {
    fs::create_dir(directory)?;
    write_raw_columns(directory, buffer)?;
    File::create_new(directory.join("time.idx"))?;
    File::create_new(directory.join("integrity.idx"))?;
    let metadata = SegmentMetadata::empty(
        NonZeroU64::new(generation).ok_or(StorageError::Overflow)?,
        created,
        block_rows,
    )?;
    metadata.write_new(directory)?;
    Ok(ActiveSegment {
        directory: directory.into(),
        metadata,
        failed: false,
    })
}
fn feed(out: &mut ActiveSegment, buffer: &mut ColumnBuffer, row: &Trade) -> Result<()> {
    if !buffer.can_accept(row) {
        out.flush(buffer, false)?;
    }
    buffer.push(row)
}
pub(crate) fn seal(
    source: &Path,
    metadata: &SegmentMetadata,
    max_id: usize,
    rows: usize,
    maintenance: (&Arc<MemoryBudget>, u64),
    sealed_at: i64,
) -> Result<(PathBuf, SegmentMetadata)> {
    seal_with(
        source,
        metadata,
        max_id,
        rows,
        maintenance,
        sealed_at,
        &mut |_| Ok(()),
    )
}
pub(crate) fn seal_with(
    source: &Path,
    metadata: &SegmentMetadata,
    max_id: usize,
    rows: usize,
    maintenance: (&Arc<MemoryBudget>, u64),
    sealed_at: i64,
    fault: &mut impl FnMut(Boundary) -> Result<()>,
) -> Result<(PathBuf, SegmentMetadata)> {
    let (maintenance, headroom) = maintenance;
    metadata.validate()?;
    if metadata.state != "sealing" {
        return Err(StorageError::Invalid(
            "sealing requires stopped row assignment",
        ));
    }
    let _memory = maintenance.reserve(
        rows.checked_mul(workspace_per_row(max_id)?)
            .and_then(|n| n.checked_add(65_536))
            .ok_or(StorageError::Overflow)?,
    )?;
    recovery::validate_prefix(source, metadata, max_id)?;
    // Shared owner/codec disk plans cannot overbook each other. External disk
    // consumption still produces I/O errors; this is not physical allocation.
    reserve_disk(
        fs2::available_space(source)?,
        disk_plan(metadata, rows)?,
        headroom,
    )?;
    let _disk = maintenance.reserve_disk(
        fs2::available_space(source)?,
        disk_plan(metadata, rows)?,
        headroom,
    )?;
    let segment = source
        .parent()
        .ok_or(StorageError::Corrupt("generation lacks segment parent"))?;
    let mut maximum = metadata.generation;
    for entry in fs::read_dir(segment)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name
            .to_str()
            .ok_or(StorageError::Corrupt("invalid generation name"))?;
        if matches!(name, "CURRENT" | "CURRENT.tmp") {
            continue;
        }
        let name = name.strip_suffix(".tmp").unwrap_or(name);
        maximum = maximum.max(recovery::sequence(
            name.strip_prefix("gen_")
                .ok_or(StorageError::Corrupt("unknown segment entry"))?,
        )?);
    }
    let generation = maximum.checked_add(1).ok_or(StorageError::Overflow)?;
    let stage = segment.join(format!("gen_{generation:06}.tmp"));
    fs::create_dir(&stage)?;
    let runs = stage.join("runs.tmp");
    fs::create_dir(&runs)?;
    fs::create_dir(runs.join("p000000"))?;
    let bytes = rows
        .checked_mul(41usize.checked_add(max_id).ok_or(StorageError::Overflow)?)
        .and_then(|n| n.checked_add(8))
        .ok_or(StorageError::Overflow)?;
    let mut buffer = ColumnBuffer::new(rows, bytes, max_id)?;
    let mut reader = RawColumnReader::open_committed(source, metadata, max_id)?;
    let mut values = Vec::new();
    values
        .try_reserve_exact(rows)
        .map_err(|_| StorageError::Allocation)?;
    let mut count = 0u64;
    let mut exhausted = false;
    while !exhausted {
        values.clear();
        for _ in 0..rows {
            match reader.next_trade()? {
                Some(row) => values.push(row),
                None => {
                    exhausted = true;
                    break;
                }
            }
        }
        if values.is_empty() && count != 0 {
            break;
        }
        // Input order is the secondary key. Unstable in-place sorting avoids an
        // unaccounted stable-sort scratch allocation while preserving equal timestamps.
        let mut order = Vec::new();
        order
            .try_reserve_exact(values.len())
            .map_err(|_| StorageError::Allocation)?;
        order.extend(0..values.len());
        order.sort_unstable_by_key(|index| (values[*index].exchange_ts().0, *index));
        count = count.checked_add(1).ok_or(StorageError::Overflow)?;
        let mut out = output(
            &run_path(&runs, 0, count),
            generation,
            metadata.created_at_ns,
            metadata.block_rows,
            &buffer,
        )?;
        for index in order {
            feed(&mut out, &mut buffer, &values[index])?;
        }
        out.flush(&mut buffer, false)?;
    }
    drop(reader);
    drop(values);
    fault(Boundary::AfterRuns)?;
    let mut pass = 0u64;
    while count > 1 {
        let next = pass.checked_add(1).ok_or(StorageError::Overflow)?;
        fs::create_dir(runs.join(format!("p{next:06}")))?;
        let mut target = 0u64;
        let mut input = 1u64;
        while input <= count {
            target = target.checked_add(1).ok_or(StorageError::Overflow)?;
            let left_path = run_path(&runs, pass, input);
            let target_path = run_path(&runs, next, target);
            if input == count {
                fs::rename(left_path, target_path)?;
                break;
            }
            let right_path = run_path(
                &runs,
                pass,
                input.checked_add(1).ok_or(StorageError::Overflow)?,
            );
            let mut left = RawColumnReader::open_committed(
                &left_path,
                &SegmentMetadata::read(&left_path)?,
                max_id,
            )?;
            let mut right = RawColumnReader::open_committed(
                &right_path,
                &SegmentMetadata::read(&right_path)?,
                max_id,
            )?;
            let mut out = output(
                &target_path,
                generation,
                metadata.created_at_ns,
                metadata.block_rows,
                &buffer,
            )?;
            let mut a = left.next_trade()?;
            let mut b = right.next_trade()?;
            while a.is_some() || b.is_some() {
                let take_left = match (&a, &b) {
                    (Some(a), Some(b)) => a.exchange_ts() <= b.exchange_ts(),
                    (Some(_), None) => true,
                    _ => false,
                };
                let row = if take_left {
                    let row = a
                        .take()
                        .ok_or(StorageError::Corrupt("missing left merge row"))?;
                    a = left.next_trade()?;
                    row
                } else {
                    let row = b
                        .take()
                        .ok_or(StorageError::Corrupt("missing right merge row"))?;
                    b = right.next_trade()?;
                    row
                };
                feed(&mut out, &mut buffer, &row)?;
            }
            out.flush(&mut buffer, false)?;
            drop(left);
            drop(right);
            input = input.checked_add(2).ok_or(StorageError::Overflow)?;
        }
        fs::remove_dir_all(runs.join(format!("p{pass:06}")))?;
        pass = next;
        count = target;
    }
    let final_run = run_path(&runs, pass, 1);
    let mut sealed = SegmentMetadata::read(&final_run)?;
    for entry in fs::read_dir(&final_run)? {
        let entry = entry?;
        filesystem::open_regular(&entry.path())?;
        fs::rename(entry.path(), stage.join(entry.file_name()))?;
    }
    fs::remove_dir_all(&runs)?;
    if sealed.committed_rows != metadata.committed_rows {
        return Err(StorageError::Corrupt("sealing changed row count"));
    }
    sealed.state = "sealed".into();
    sealed.sorted = true;
    sealed.sealed_at_ns = Some(sealed_at);
    sealed.index_checksums = Some(recovery::index_checksums(&stage, &sealed)?);
    sealed.validate()?;
    filesystem::atomic_metadata(&stage.join("segment.meta"), &sealed)?;
    recovery::validate_prefix(&stage, &sealed, max_id)?;
    for entry in fs::read_dir(&stage)? {
        filesystem::open_regular(&entry?.path())?.sync_all()?;
    }
    filesystem::sync_directory(&stage)?;
    fault(Boundary::BeforeRename)?;
    let directory = segment.join(format!("gen_{generation:06}"));
    fs::rename(&stage, &directory)?;
    filesystem::sync_directory(segment)?;
    fault(Boundary::BeforeCurrent)?;
    let temporary = segment.join("CURRENT.tmp");
    let mut current = File::create_new(&temporary)?;
    writeln!(current, "gen_{generation:06}")?;
    current.sync_all()?;
    drop(current);
    fs::rename(&temporary, segment.join("CURRENT"))?;
    filesystem::sync_directory(segment)?;
    fault(Boundary::AfterCurrent)?;
    fault(Boundary::BeforeCatalog)?;
    Ok((directory, sealed))
}

#[cfg(test)]
mod tests {
    use super::*;
    use market_types::{FixedPoint, Timestamp, TradeSide};
    fn fixture() -> (tempfile::TempDir, ActiveSegment, Vec<Trade>) {
        let root = tempfile::tempdir().unwrap();
        let stage = root.path().join("000001/gen_000001.tmp");
        fs::create_dir_all(&stage).unwrap();
        let mut buffer = ColumnBuffer::new(32, 8192, 64).unwrap();
        let mut source = ActiveSegment::publish_initial(
            &stage,
            SegmentMetadata::empty(NonZeroU64::new(1).unwrap(), 0, 2).unwrap(),
            &buffer,
        )
        .unwrap();
        let mut rows = Vec::new();
        for (index, ts) in [3, 1, 3, 0, 1, 2, 1, 0, 3].into_iter().enumerate() {
            let row = Trade::new(
                Timestamp(ts),
                Timestamp(index as i64),
                FixedPoint(-(index as i64)),
                FixedPoint(index as i64 + 1),
                TradeSide::Sell,
                format!("source-{index}-ą"),
                64,
            )
            .unwrap();
            buffer.push(&row).unwrap();
            rows.push(row);
        }
        source.flush(&mut buffer, false).unwrap();
        source.stop_assigning().unwrap();
        (root, source, rows)
    }
    #[test]
    fn multiple_merge_passes_preserve_stable_ties_and_every_projected_value() {
        let (_root, source, mut expected) = fixture();
        let budget = MemoryBudget::new(1_048_576);
        let (directory, sealed) = seal(
            &source.directory,
            &source.metadata,
            64,
            2,
            (&budget, 128 * 1_048_576),
            1,
        )
        .unwrap();
        assert_eq!(budget.used(), 0);
        assert_eq!(sealed.state, "sealed");
        assert!(sealed.sorted);
        assert_eq!(sealed.generation, 2);
        expected.sort_by_key(|row| row.exchange_ts());
        let mut read = RawColumnReader::open_committed(&directory, &sealed, 64).unwrap();
        for row in expected {
            assert_eq!(read.next_trade().unwrap(), Some(row));
        }
        assert!(read.next_trade().unwrap().is_none());
        assert!(!directory.join("runs.tmp").exists());
        recovery::validate_prefix(&directory, &sealed, 64).unwrap();
        assert_eq!(
            recovery::selected(directory.parent().unwrap())
                .unwrap()
                .unwrap()
                .1,
            sealed
        );
    }
    #[test]
    fn publication_failures_select_exactly_one_complete_generation() {
        for boundary in [
            Boundary::AfterRuns,
            Boundary::BeforeRename,
            Boundary::BeforeCurrent,
            Boundary::AfterCurrent,
            Boundary::BeforeCatalog,
        ] {
            let (_root, source, _) = fixture();
            let budget = MemoryBudget::new(1_048_576);
            let error = seal_with(
                &source.directory,
                &source.metadata,
                64,
                2,
                (&budget, 128 * 1_048_576),
                1,
                &mut |point| {
                    if point == boundary {
                        Err(StorageError::Io(std::io::ErrorKind::StorageFull.into()))
                    } else {
                        Ok(())
                    }
                },
            );
            assert!(error.is_err());
            let (directory, selected) = recovery::selected(source.directory.parent().unwrap())
                .unwrap()
                .unwrap();
            let published = matches!(boundary, Boundary::AfterCurrent | Boundary::BeforeCatalog);
            assert_eq!(selected.generation, if published { 2 } else { 1 });
            assert_eq!(selected.committed_rows, 9);
            recovery::validate_prefix(&directory, &selected, 64).unwrap();
            assert_eq!(budget.used(), 0);
        }
    }
    #[test]
    fn insufficient_workspace_fails_before_creating_a_generation() {
        let (_root, source, _) = fixture();
        let budget = MemoryBudget::new(64);
        assert!(run_capacity(&budget, 64, 100).is_err());
        assert!(
            seal(
                &source.directory,
                &source.metadata,
                64,
                2,
                (&budget, 128 * 1_048_576),
                1
            )
            .is_err()
        );
        assert_eq!(
            fs::read_dir(source.directory.parent().unwrap())
                .unwrap()
                .count(),
            2
        );
    }
    #[test]
    fn disk_admission_is_checked_with_headroom_and_checked_arithmetic() {
        assert!(reserve_disk(128 * 1_048_576, 1, 128 * 1_048_576).is_err());
        reserve_disk(130 * 1_048_576, 2 * 1_048_576, 128 * 1_048_576).unwrap();
        assert!(reserve_disk(1, u64::MAX, 0).is_err());
        let metadata = SegmentMetadata::empty(NonZeroU64::new(1).unwrap(), 0, 1).unwrap();
        assert!(disk_plan(&metadata, 0).is_err());
        assert!(disk_plan(&metadata, 1).unwrap() >= 2 * 1_048_576);
    }
}
