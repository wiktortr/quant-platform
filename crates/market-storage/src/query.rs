//! Bounded top-k chronological queries over pinned disk prefixes and copied RAM rows.
use crate::{
    Result, StorageError,
    catalog::{Generation, SegmentKey},
    index::TimeBlock,
    memory::{MemoryBudget, Reservation},
    resources::{ColumnRead, Resources},
};
use market_types::{InstrumentId, Trade, TradeSide};
use std::{
    collections::{BinaryHeap, hash_map::RandomState},
    hash::BuildHasher,
    mem::size_of,
    str::FromStr,
    sync::Arc,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Column {
    ExchangeTs,
    ReceiveTs,
    Price,
    Quantity,
    Side,
    TradeId,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Projection(u8);
impl Projection {
    pub const ALL: Self = Self(63);
    pub fn new(columns: &[Column]) -> Result<Self> {
        let mut mask = 0;
        for column in columns {
            let bit = 1 << (*column as u8);
            if mask & bit != 0 {
                return Err(StorageError::Invalid("duplicate projection column"));
            }
            mask |= bit;
        }
        if mask == 0 {
            return Err(StorageError::Invalid("empty projection"));
        }
        Ok(Self(mask))
    }
    pub fn contains(self, column: Column) -> bool {
        self.0 & (1 << (column as u8)) != 0
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cursor(String);
impl Cursor {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
impl FromStr for Cursor {
    type Err = StorageError;
    fn from_str(value: &str) -> Result<Self> {
        if value.len() != 96
            || !value
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return Err(StorageError::InvalidCursor);
        }
        Ok(Self(value.into()))
    }
}
#[derive(Debug, Clone)]
pub struct Query {
    pub from: i64,
    pub to: i64,
    pub columns: Projection,
    pub limit: usize,
    pub max_bytes: usize,
    pub cursor: Option<Cursor>,
}
impl Query {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.from >= self.to || self.limit == 0 || self.max_bytes < 1024 {
            return Err(StorageError::Invalid(
                "invalid range, row limit or byte budget",
            ));
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProjectedTrade {
    pub exchange_ts: Option<i64>,
    pub receive_ts: Option<i64>,
    pub price: Option<i64>,
    pub quantity: Option<i64>,
    pub side: Option<TradeSide>,
    pub trade_id: Option<String>,
}
impl ProjectedTrade {
    fn estimated_bytes(&self) -> Result<usize> {
        // Conservative JSON budget: names, decimal-string i64s and worst-case escapes.
        let mut bytes = 256usize;
        if let Some(id) = &self.trade_id {
            bytes = bytes
                .checked_add(id.len().checked_mul(6).ok_or(StorageError::Overflow)?)
                .ok_or(StorageError::Overflow)?;
        }
        Ok(bytes)
    }
}
#[derive(Debug, Default, Clone)]
pub struct QueryDiagnostics {
    pub segments_examined: u64,
    pub blocks_pruned: u64,
    pub blocks_read: u64,
    pub mapped_opens: u64,
}
pub struct QueryPage {
    pub instrument_id: InstrumentId,
    pub revision: u64,
    pub rows: Vec<ProjectedTrade>,
    pub next_cursor: Option<Cursor>,
    pub diagnostics: QueryDiagnostics,
    _memory: Reservation,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct RowKey {
    timestamp: i64,
    segment: SegmentKey,
    ordinal: u64,
}
#[derive(Clone, Copy)]
enum Source {
    Disk {
        generation: usize,
        row: u64,
        block: u64,
        descriptor: TimeBlock,
    },
    Ram {
        segment: usize,
        row: usize,
    },
}
struct Candidate {
    key: RowKey,
    source: Source,
}
impl PartialEq for Candidate {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}
impl Eq for Candidate {}
impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key.cmp(&other.key)
    }
}
pub(crate) struct RamRow {
    pub(crate) ordinal: u64,
    pub(crate) trade: Trade,
}
pub(crate) struct RamSegment {
    pub(crate) key: SegmentKey,
    pub(crate) rows: Vec<RamRow>,
}
/// An owned library view, not a server-side snapshot session. Existing views remain
/// readable across flush/sealing; network pagination captures a fresh view each time.
pub struct TradeSnapshot {
    pub(crate) instrument: InstrumentId,
    pub(crate) from: i64,
    pub(crate) to: i64,
    pub(crate) revision: u64,
    pub(crate) generations: Vec<Arc<Generation>>,
    pub(crate) ram: Vec<RamSegment>,
    pub(crate) budget: Arc<MemoryBudget>,
    pub(crate) resources: Arc<Resources>,
    pub(crate) authenticator: Arc<RandomState>,
    pub(crate) max_id: usize,
    pub(crate) _memory: Reservation,
    pub(crate) _owner: Arc<std::fs::File>,
}
fn reserve_vec<T>(count: usize) -> Result<Vec<T>> {
    let mut rows = Vec::new();
    rows.try_reserve_exact(count)
        .map_err(|_| StorageError::Allocation)?;
    Ok(rows)
}
fn open(
    generation: &Generation,
    name: &str,
    length: u64,
    resources: &Resources,
    diagnostics: &mut QueryDiagnostics,
    max_id: usize,
) -> Result<ColumnRead> {
    let read = resources.logical(
        &generation.directory,
        &generation.metadata,
        name,
        length,
        Arc::clone(&generation.owner),
        Arc::clone(&generation.pin),
        crate::compression::block_bound(&generation.metadata, max_id)?,
    )?;
    if read.mapped_opens() != 0 {
        diagnostics.mapped_opens = diagnostics
            .mapped_opens
            .checked_add(read.mapped_opens())
            .ok_or(StorageError::Overflow)?;
    }
    Ok(read)
}
fn offset(read: &mut ColumnRead, row: u64) -> Result<u64> {
    let mut bytes = [0u8; 8];
    read.read(
        row.checked_mul(8).ok_or(StorageError::Overflow)?,
        &mut bytes,
    )?;
    Ok(u64::from_le_bytes(bytes))
}
fn crc_value(bytes: &[u8; 32], column: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(
        bytes[column * 4..column * 4 + 4]
            .try_into()
            .map_err(|_| StorageError::Overflow)?,
    ))
}
impl TradeSnapshot {
    fn tag(&self, query: &Query, key: RowKey) -> u64 {
        self.authenticator.hash_one((
            self.instrument,
            query.from,
            query.to,
            query.columns,
            query.limit,
            query.max_bytes,
            self.revision,
            key,
        ))
    }
    fn cursor_key(&self, query: &Query) -> Result<Option<RowKey>> {
        let Some(cursor) = &query.cursor else {
            return Ok(None);
        };
        let mut values = [0u64; 6];
        for (value, chunk) in values
            .iter_mut()
            .zip(cursor.0.as_bytes().as_chunks::<16>().0.iter())
        {
            *value = u64::from_str_radix(
                std::str::from_utf8(chunk).map_err(|_| StorageError::InvalidCursor)?,
                16,
            )
            .map_err(|_| StorageError::InvalidCursor)?;
        }
        if values[0] != self.revision {
            return Err(StorageError::CursorStale);
        }
        let key = RowKey {
            timestamp: values[1] as i64,
            segment: SegmentKey {
                partition: values[2] as i64,
                sequence: values[3],
            },
            ordinal: values[4],
        };
        if values[5] != self.tag(query, key) {
            return Err(StorageError::InvalidCursor);
        }
        Ok(Some(key))
    }
    fn cursor(&self, query: &Query, key: RowKey) -> Cursor {
        Cursor(format!(
            "{:016x}{:016x}{:016x}{:016x}{:016x}{:016x}",
            self.revision,
            key.timestamp as u64,
            key.segment.partition as u64,
            key.segment.sequence,
            key.ordinal,
            self.tag(query, key)
        ))
    }
    pub fn scan(&self, query: Query) -> Result<QueryPage> {
        if self
            .generations
            .iter()
            .any(|g| g.corrupted.load(std::sync::atomic::Ordering::Acquire))
        {
            return Err(StorageError::Corrupt(
                "query intersects unavailable generation",
            ));
        }
        let result = self.scan_inner(query);
        if matches!(result, Err(StorageError::Corrupt(_))) {
            for g in &self.generations {
                g.corrupted
                    .store(true, std::sync::atomic::Ordering::Release);
            }
        }
        result
    }
    fn scan_inner(&self, query: Query) -> Result<QueryPage> {
        query.validate()?;
        if query.from != self.from || query.to != self.to {
            return Err(StorageError::Invalid("query differs from snapshot range"));
        }
        let after = self.cursor_key(&query)?;
        let capacity = query.limit.checked_add(1).ok_or(StorageError::Overflow)?;
        let row_bytes = self
            .max_id
            .checked_add(size_of::<ProjectedTrade>() + size_of::<Candidate>() * 2 + 128)
            .ok_or(StorageError::Overflow)?;
        let memory = self.budget.reserve(
            capacity
                .checked_mul(row_bytes)
                .and_then(|n| n.checked_add(32_768))
                .ok_or(StorageError::Overflow)?,
        )?;
        let mut heap = BinaryHeap::new();
        heap.try_reserve_exact(capacity)
            .map_err(|_| StorageError::Allocation)?;
        let mut diagnostics = QueryDiagnostics::default();
        let mut offer = |candidate: Candidate| {
            if after.is_some_and(|key| candidate.key <= key) {
                return;
            }
            if heap.len() < capacity {
                heap.push(candidate);
            } else if heap.peek().is_some_and(|worst| candidate.key < worst.key) {
                heap.pop();
                heap.push(candidate);
            }
        };
        for (number, generation) in self.generations.iter().enumerate() {
            if generation.metadata.committed_rows == 0 {
                continue;
            }
            diagnostics.segments_examined = diagnostics
                .segments_examined
                .checked_add(1)
                .ok_or(StorageError::Overflow)?;
            let expected = generation
                .metadata
                .index_checksums
                .ok_or(StorageError::Corrupt("snapshot lacks index checksums"))?;
            for (name, crc) in [("time", expected.time), ("integrity", expected.integrity)] {
                let size = generation.metadata.indexes[name].data_bytes;
                let mut read = open(
                    generation,
                    &format!("{name}.idx"),
                    size,
                    &self.resources,
                    &mut diagnostics,
                    self.max_id,
                )?;
                if read.crc(0, size)? != crc {
                    return Err(StorageError::Corrupt("query index checksum mismatch"));
                }
            }
            let mut time = open(
                generation,
                "time.idx",
                generation.metadata.indexes["time"].data_bytes,
                &self.resources,
                &mut diagnostics,
                self.max_id,
            )?;
            let mut timestamps = open(
                generation,
                "exchange_ts.col",
                generation.metadata.columns["exchange_ts"].original_bytes,
                &self.resources,
                &mut diagnostics,
                self.max_id,
            )?;
            let mut integrity = open(
                generation,
                "integrity.idx",
                generation.metadata.indexes["integrity"].data_bytes,
                &self.resources,
                &mut diagnostics,
                self.max_id,
            )?;
            let mut next_row = 0u64;
            for block_index in 0..generation.metadata.committed_blocks {
                let mut bytes = [0u8; 32];
                time.read(
                    block_index.checked_mul(32).ok_or(StorageError::Overflow)?,
                    &mut bytes,
                )?;
                let block = TimeBlock::decode(bytes)?;
                let end = block
                    .start
                    .checked_add(u64::from(block.count))
                    .ok_or(StorageError::Overflow)?;
                if block.start != next_row
                    || block.count > generation.metadata.block_rows
                    || end > generation.metadata.committed_rows
                {
                    return Err(StorageError::Corrupt("query block coverage mismatch"));
                }
                next_row = end;
                if block.max < query.from || block.min >= query.to {
                    diagnostics.blocks_pruned = diagnostics
                        .blocks_pruned
                        .checked_add(1)
                        .ok_or(StorageError::Overflow)?;
                    continue;
                }
                diagnostics.blocks_read = diagnostics
                    .blocks_read
                    .checked_add(1)
                    .ok_or(StorageError::Overflow)?;
                integrity.read(
                    block_index.checked_mul(32).ok_or(StorageError::Overflow)?,
                    &mut bytes,
                )?;
                if bytes[28..] != [0; 4] {
                    return Err(StorageError::Corrupt(
                        "integrity reserved bytes are nonzero",
                    ));
                }
                if timestamps.crc(
                    block.start.checked_mul(8).ok_or(StorageError::Overflow)?,
                    u64::from(block.count) * 8,
                )? != crc_value(&bytes, 0)?
                {
                    return Err(StorageError::Corrupt("timestamp checksum mismatch"));
                }
                for row in block.start..end {
                    let mut value = [0u8; 8];
                    timestamps.read(
                        row.checked_mul(8).ok_or(StorageError::Overflow)?,
                        &mut value,
                    )?;
                    let timestamp = i64::from_le_bytes(value);
                    if query.from <= timestamp && timestamp < query.to {
                        offer(Candidate {
                            key: RowKey {
                                timestamp,
                                segment: generation.key,
                                ordinal: row,
                            },
                            source: Source::Disk {
                                generation: number,
                                row,
                                block: block_index,
                                descriptor: block,
                            },
                        });
                    }
                }
            }
            if next_row != generation.metadata.committed_rows {
                return Err(StorageError::Corrupt("query index does not cover rows"));
            }
        }
        for (segment, ram) in self.ram.iter().enumerate() {
            for (row, record) in ram.rows.iter().enumerate() {
                let timestamp = record.trade.exchange_ts().0;
                if query.from <= timestamp && timestamp < query.to {
                    offer(Candidate {
                        key: RowKey {
                            timestamp,
                            segment: ram.key,
                            ordinal: record.ordinal,
                        },
                        source: Source::Ram { segment, row },
                    });
                }
            }
        }
        let candidates = heap.into_sorted_vec();
        let mut result = reserve_vec(query.limit.min(candidates.len()))?;
        let mut bytes = 1024usize;
        let mut last = None;
        let mut more = false;
        for candidate in candidates {
            if result.len() == query.limit {
                more = true;
                break;
            }
            let projected = match candidate.source {
                Source::Ram { segment, row } => {
                    project_ram(&self.ram[segment].rows[row].trade, query.columns)?
                }
                Source::Disk {
                    generation,
                    row,
                    block,
                    descriptor,
                } => self.project_disk(
                    &self.generations[generation],
                    row,
                    block,
                    descriptor,
                    query.columns,
                    &mut diagnostics,
                )?,
            };
            let next = bytes
                .checked_add(projected.estimated_bytes()?)
                .ok_or(StorageError::Overflow)?;
            if next > query.max_bytes {
                if result.is_empty() {
                    return Err(StorageError::Limit(
                        "one projected row exceeds response byte budget",
                    ));
                }
                more = true;
                break;
            }
            bytes = next;
            last = Some(candidate.key);
            result.push(projected);
        }
        let next_cursor = if more {
            Some(self.cursor(
                &query,
                last.ok_or(StorageError::Corrupt("pagination lacks last row"))?,
            ))
        } else {
            None
        };
        Ok(QueryPage {
            instrument_id: self.instrument,
            revision: self.revision,
            rows: result,
            next_cursor,
            diagnostics,
            _memory: memory,
        })
    }
    fn project_disk(
        &self,
        generation: &Generation,
        row: u64,
        block_number: u64,
        block: TimeBlock,
        projection: Projection,
        diagnostics: &mut QueryDiagnostics,
    ) -> Result<ProjectedTrade> {
        let mut checks = open(
            generation,
            "integrity.idx",
            generation.metadata.indexes["integrity"].data_bytes,
            &self.resources,
            diagnostics,
            self.max_id,
        )?;
        let mut expected = [0u8; 32];
        checks.read(
            block_number.checked_mul(32).ok_or(StorageError::Overflow)?,
            &mut expected,
        )?;
        drop(checks);
        let mut result = ProjectedTrade::default();
        for (column, name) in [
            (Column::ExchangeTs, "exchange_ts"),
            (Column::ReceiveTs, "receive_ts"),
            (Column::Price, "price"),
            (Column::Quantity, "quantity"),
            (Column::Side, "side"),
            (Column::TradeId, "trade_id"),
        ] {
            if !projection.contains(column) {
                continue;
            }
            if column == Column::TradeId {
                let mut offsets = open(
                    generation,
                    "trade_id.offsets",
                    generation.metadata.trade_id_offsets.data_bytes,
                    &self.resources,
                    diagnostics,
                    self.max_id,
                )?;
                let end_row = block
                    .start
                    .checked_add(u64::from(block.count))
                    .ok_or(StorageError::Overflow)?;
                let start = offset(&mut offsets, block.start)?;
                let end = offset(&mut offsets, end_row)?;
                let length = end
                    .checked_sub(start)
                    .ok_or(StorageError::Corrupt("ID block offsets decrease"))?;
                let offset_start = block.start.checked_mul(8).ok_or(StorageError::Overflow)?;
                if offsets.crc(offset_start, (u64::from(block.count) + 1) * 8)?
                    != crc_value(&expected, 6)?
                {
                    return Err(StorageError::Corrupt("ID offset checksum mismatch"));
                }
                let a = offset(&mut offsets, row)?;
                let b = offset(
                    &mut offsets,
                    row.checked_add(1).ok_or(StorageError::Overflow)?,
                )?;
                drop(offsets);
                let size = b
                    .checked_sub(a)
                    .filter(|n| *n > 0 && *n <= self.max_id as u64)
                    .ok_or(StorageError::Corrupt("ID length outside configured bound"))?;
                let mut payload = open(
                    generation,
                    "trade_id.col",
                    generation.metadata.columns["trade_id"].original_bytes,
                    &self.resources,
                    diagnostics,
                    self.max_id,
                )?;
                if payload.crc(start, length)? != crc_value(&expected, 5)? {
                    return Err(StorageError::Corrupt("ID payload checksum mismatch"));
                }
                let mut value = reserve_vec(size as usize)?;
                value.resize(size as usize, 0);
                payload.read(a, &mut value)?;
                result.trade_id = Some(
                    String::from_utf8(value)
                        .map_err(|_| StorageError::Corrupt("ID is not UTF-8"))?,
                );
            } else {
                let width = if column == Column::Side { 1u64 } else { 8 };
                let mut read = open(
                    generation,
                    &format!("{name}.col"),
                    generation.metadata.columns[name].original_bytes,
                    &self.resources,
                    diagnostics,
                    self.max_id,
                )?;
                let start = block
                    .start
                    .checked_mul(width)
                    .ok_or(StorageError::Overflow)?;
                if read.crc(start, u64::from(block.count) * width)?
                    != crc_value(&expected, column as usize)?
                {
                    return Err(StorageError::Corrupt("selected column checksum mismatch"));
                }
                let mut value = [0u8; 8];
                read.read(
                    row.checked_mul(width).ok_or(StorageError::Overflow)?,
                    &mut value[..width as usize],
                )?;
                let number = i64::from_le_bytes(value);
                match column {
                    Column::ExchangeTs => result.exchange_ts = Some(number),
                    Column::ReceiveTs => result.receive_ts = Some(number),
                    Column::Price => result.price = Some(number),
                    Column::Quantity => {
                        if number <= 0 {
                            return Err(StorageError::Corrupt("nonpositive quantity"));
                        }
                        result.quantity = Some(number);
                    }
                    Column::Side => result.side = Some(TradeSide::try_from(value[0])?),
                    Column::TradeId => {}
                }
            }
        }
        Ok(result)
    }
}
fn project_ram(trade: &Trade, projection: Projection) -> Result<ProjectedTrade> {
    let trade_id = if projection.contains(Column::TradeId) {
        let mut id = String::new();
        id.try_reserve_exact(trade.trade_id().len())
            .map_err(|_| StorageError::Allocation)?;
        id.push_str(trade.trade_id());
        Some(id)
    } else {
        None
    };
    Ok(ProjectedTrade {
        exchange_ts: projection
            .contains(Column::ExchangeTs)
            .then_some(trade.exchange_ts().0),
        receive_ts: projection
            .contains(Column::ReceiveTs)
            .then_some(trade.receive_ts().0),
        price: projection
            .contains(Column::Price)
            .then_some(trade.price().0),
        quantity: projection
            .contains(Column::Quantity)
            .then_some(trade.quantity().0),
        side: projection.contains(Column::Side).then_some(trade.side()),
        trade_id,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn projection_rejects_empty_and_duplicate_columns() {
        assert!(Projection::new(&[]).is_err());
        assert!(Projection::new(&[Column::Price, Column::Price]).is_err());
        let projection = Projection::new(&[Column::Price, Column::TradeId]).unwrap();
        assert!(projection.contains(Column::Price));
        assert!(!projection.contains(Column::Quantity));
    }
    #[test]
    fn cursor_syntax_is_bounded_and_canonical() {
        for token in [
            "".to_owned(),
            "0".repeat(95),
            "0".repeat(97),
            "x".repeat(96),
            "A".repeat(96),
        ] {
            assert!(token.parse::<Cursor>().is_err());
        }
        assert_eq!(
            "0".repeat(96).parse::<Cursor>().unwrap().as_str(),
            "0".repeat(96)
        );
    }
    #[test]
    fn projection_preserves_fixed_point_bounds_and_only_selected_fields() {
        let trade = Trade::new(
            market_types::Timestamp(i64::MIN),
            market_types::Timestamp(i64::MAX),
            market_types::FixedPoint(i64::MIN),
            market_types::FixedPoint(i64::MAX),
            TradeSide::Unknown,
            "ą\n".into(),
            64,
        )
        .unwrap();
        let row = project_ram(
            &trade,
            Projection::new(&[Column::Price, Column::TradeId]).unwrap(),
        )
        .unwrap();
        assert_eq!(row.price, Some(i64::MIN));
        assert_eq!(row.trade_id.as_deref(), Some("ą\n"));
        assert_eq!(row.quantity, None);
        assert_eq!(row.exchange_ts, None);
        assert!(row.estimated_bytes().unwrap() >= row.trade_id.as_ref().unwrap().len() * 6);
    }
}
