use market_storage::inspection::{InspectionSegment, InspectionSnapshot};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
fn text(n: u64) -> String {
    n.to_string()
}
fn execution_bytes(
    s: &InspectionSegment,
    include_index: bool,
) -> Result<u64, market_storage::StorageError> {
    s.metadata
        .committed_rows
        .checked_mul(if include_index { 22 } else { 18 })
        .and_then(|n| n.checked_add(s.metadata.label_bytes))
        .ok_or(market_storage::StorageError::Overflow)
}
pub(crate) fn logical(s: &InspectionSegment) -> Result<u64, market_storage::StorageError> {
    s.metadata
        .columns
        .values()
        .try_fold(s.metadata.trade_id_offsets.original_bytes, |n, c| {
            n.checked_add(c.original_bytes)
                .ok_or(market_storage::StorageError::Overflow)
        })?
        .checked_add(execution_bytes(s, false)?)
        .and_then(|n| n.checked_add(s.buffered_bytes))
        .ok_or(market_storage::StorageError::Overflow)
}
pub(crate) fn physical(s: &InspectionSegment) -> Result<u64, market_storage::StorageError> {
    s.metadata
        .columns
        .values()
        .chain(s.metadata.indexes.values())
        .try_fold(s.metadata.trade_id_offsets.data_bytes, |n, c| {
            n.checked_add(c.data_bytes)
                .ok_or(market_storage::StorageError::Overflow)
        })?
        .checked_add(execution_bytes(s, true)?)
        .ok_or(market_storage::StorageError::Overflow)
}
pub(crate) fn segment(s: &InspectionSegment) -> Result<Value, market_storage::StorageError> {
    let m = &s.metadata;
    let original = m
        .columns
        .values()
        .try_fold(m.trade_id_offsets.original_bytes, |n, c| {
            n.checked_add(c.original_bytes)
                .ok_or(market_storage::StorageError::Overflow)
        })?;
    let encoded = m
        .columns
        .values()
        .try_fold(m.trade_id_offsets.data_bytes, |n, c| {
            n.checked_add(c.data_bytes)
                .ok_or(market_storage::StorageError::Overflow)
        })?;
    let extra = execution_bytes(s, false)?;
    let original = original
        .checked_add(extra)
        .ok_or(market_storage::StorageError::Overflow)?;
    let encoded = encoded
        .checked_add(extra)
        .ok_or(market_storage::StorageError::Overflow)?;
    let mut columns=m.columns.iter().map(|(name,c)|json!({"name":name,"type":if name=="side"{"u8"}else if name=="trade_id"{"utf8"}else{"i64"},"original_bytes":text(c.original_bytes),"encoded_bytes":text(c.data_bytes),"codec":m.codec})).collect::<Vec<_>>();
    columns.push(json!({"name":"trade_id.offsets","type":"u64","original_bytes":text(m.trade_id_offsets.original_bytes),"encoded_bytes":text(m.trade_id_offsets.data_bytes),"codec":"none"}));
    let n = m.committed_rows;
    let wide = n
        .checked_mul(8)
        .ok_or(market_storage::StorageError::Overflow)?;
    for (name, kind, size) in [
        ("trade_type", "u8", n),
        ("sequence_id.validity", "u8", n),
        ("sequence_id", "u64", wide),
        ("trade_type_raw.offsets", "u64", wide),
        ("trade_type_raw", "utf8", m.label_bytes),
    ] {
        columns.push(json!({"name":name,"type":kind,"original_bytes":text(size),"encoded_bytes":text(size),"codec":"none"}));
    }
    Ok(
        json!({"id":format!("{:06}",s.sequence),"partition":s.partition.name(),"generation":m.generation,"layout_version":1,"format_version":m.format_version,"schema_version":m.schema_version,"state":if s.corrupted {"corrupted"}else{&m.state},"compression_state":s.compression_state,
        "created_at":m.created_at_ns.to_string(),"sealed_at":m.sealed_at_ns.map(|n|n.to_string()),"committed_rows":text(m.committed_rows),"buffered_rows":text(s.buffered_rows),"row_count":text(m.committed_rows.checked_add(s.buffered_rows).ok_or(market_storage::StorageError::Overflow)?),"min_exchange_ts":s.min.map(|n|n.to_string()),"max_exchange_ts":s.max.map(|n|n.to_string()),"sorted":m.sorted,
        "logical_data_bytes":text(logical(s)?),"current_generation_bytes":text(physical(s)?),"compression":{"codec":m.codec,"level":m.compression_level},"compression_ratio":if encoded>0{Some(original as f64/encoded as f64)}else{None},
        "indexes":{"time":{"type":"sparse_min_max","entries":text(m.committed_blocks),"block_rows_max":m.block_rows,"size_bytes":text(m.indexes["time"].data_bytes)},"integrity":{"algorithm":"crc32","entries":text(m.committed_blocks),"size_bytes":text(m.indexes["integrity"].data_bytes),"status":"validated_at_open_or_publication"},"compression":{"available":m.codec=="zstd","entries":text(if m.codec=="zstd"{m.committed_blocks.checked_mul(6).ok_or(market_storage::StorageError::Overflow)?}else{0}),"size_bytes":text(m.indexes.get("compression").map_or(0,|d|d.data_bytes))}},
        "columns":columns,"retired_generation_count":text(s.retired_count),"retired_generation_bytes":text(s.retired_bytes)}),
    )
}
pub(crate) fn partitions(
    segments: &[&InspectionSegment],
) -> Result<Vec<Value>, market_storage::StorageError> {
    let mut groups: BTreeMap<i64, Vec<&InspectionSegment>> = BTreeMap::new();
    for s in segments {
        groups.entry(s.partition.start().0).or_default().push(s);
    }
    groups.values().map(|group|{let first=group[0];let mut committed=0u64;let mut buffered=0u64;let mut bytes=0u64;let mut data=0u64;
        for s in group{committed=committed.checked_add(s.metadata.committed_rows).ok_or(market_storage::StorageError::Overflow)?;buffered=buffered.checked_add(s.buffered_rows).ok_or(market_storage::StorageError::Overflow)?;bytes=bytes.checked_add(physical(s)?).ok_or(market_storage::StorageError::Overflow)?;data=data.checked_add(logical(s)?).ok_or(market_storage::StorageError::Overflow)?;}
        Ok(json!({"id":first.partition.name(),"start_ts":first.partition.start().0.to_string(),"end_ts":first.partition.end().0.to_string(),"segment_count":text(group.len() as u64),"active_segment_count":text(group.iter().filter(|s|s.metadata.state=="active").count() as u64),"compressed_segment_count":text(group.iter().filter(|s|s.metadata.codec=="zstd").count() as u64),"committed_rows":text(committed),"buffered_rows":text(buffered),"current_generation_bytes":text(bytes),"logical_data_bytes":text(data)}))
    }).collect()
}
pub(crate) fn stats(
    view: &InspectionSnapshot,
    id: Option<market_types::InstrumentId>,
    uptime: u64,
    memory_budget: u64,
) -> Result<Value, market_storage::StorageError> {
    let mut states = BTreeMap::<String, String>::new();
    let mut compression = BTreeMap::<String, String>::new();
    let segments = view
        .segments
        .iter()
        .filter(|s| id.is_none_or(|id| s.instrument == id))
        .collect::<Vec<_>>();
    let partitions = segments
        .iter()
        .map(|s| (s.instrument.to_string(), s.partition.start().0))
        .collect::<BTreeSet<_>>();
    let mut committed = 0u64;
    let mut buffered = 0u64;
    let mut original = 0u64;
    let mut current = 0u64;
    let retired = view
        .retired
        .iter()
        .filter(|(instrument, _)| id.is_none_or(|id| *instrument == id))
        .try_fold(0u64, |sum, (_, bytes)| {
            sum.checked_add(*bytes)
                .ok_or(market_storage::StorageError::Overflow)
        })?;
    let mut lifecycle = BTreeMap::<&str, u64>::new();
    let mut codecs = BTreeMap::<&str, u64>::new();
    for s in &segments {
        *lifecycle
            .entry(if s.corrupted {
                "corrupted"
            } else {
                &s.metadata.state
            })
            .or_default() += 1;
        *codecs.entry(&s.compression_state).or_default() += 1;
        committed = committed
            .checked_add(s.metadata.committed_rows)
            .ok_or(market_storage::StorageError::Overflow)?;
        buffered = buffered
            .checked_add(s.buffered_rows)
            .ok_or(market_storage::StorageError::Overflow)?;
        original = original
            .checked_add(logical(s)?)
            .ok_or(market_storage::StorageError::Overflow)?;
        current = current
            .checked_add(physical(s)?)
            .ok_or(market_storage::StorageError::Overflow)?;
    }
    for (name, count) in lifecycle {
        states.insert(name.into(), text(count));
    }
    for (name, count) in codecs {
        compression.insert(name.into(), text(count));
    }
    Ok(
        json!({"uptime_seconds":uptime,"instrument_count":text(view.instruments.iter().filter(|(m,_)|id.is_none_or(|id|m.uuid==id)).count() as u64),"partition_count":text(partitions.len() as u64),"segment_count":text(segments.len() as u64),"segment_counts":states,"compression_counts":compression,
        "committed_rows":text(committed),"buffered_rows":text(buffered),"logical_data_bytes":text(original),"current_generation_bytes":text(current),"retired_generation_bytes":text(retired),"temporary_bytes":text(view.disk.temporary_bytes),"disk_available_bytes":text(view.disk.available_bytes),"disk_sampled_at":view.disk.sampled_at_ns.to_string(),"managed_memory_bytes":text(view.stats.managed_memory_bytes as u64),"memory_budget_bytes":text(memory_budget),"compression_queue_size":text(view.stats.compression_pending as u64),"maintenance":{"state":if view.stats.maintenance_error.is_some(){"failed"}else{"running"},"compression_completed":text(view.stats.compression_completed)},"disk_measurement":"file_lengths_excluding_current_metadata; temporary lengths include metadata; available capacity is OS-reported and periodically sampled"}),
    )
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn empty_partition_groups_are_bounded_and_empty() {
        assert!(partitions(&[]).unwrap().is_empty());
    }
}
