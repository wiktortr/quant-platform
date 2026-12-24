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
    TradeType,
    SequenceId,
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
    pub execution: market_types::Execution,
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
                // One bounded timestamp block replaces a CRC pass followed by
                // per-row positional seeks/reads. The same bytes are verified and used.
                let size = usize::try_from(
                    u64::from(block.count)
                        .checked_mul(8)
                        .ok_or(StorageError::Overflow)?,
                )
                .map_err(|_| StorageError::Overflow)?;
                let _timestamp_memory = self.budget.reserve(size)?;
                let mut values = reserve_vec(size)?;
                values.resize(size, 0);
                timestamps.read(
                    block.start.checked_mul(8).ok_or(StorageError::Overflow)?,
                    &mut values,
                )?;
                if crc32fast::hash(&values) != crc_value(&bytes, 0)? {
                    return Err(StorageError::Corrupt("timestamp checksum mismatch"));
                }
                for (local, chunk) in values.as_chunks::<8>().0.iter().enumerate() {
                    let row = block
                        .start
                        .checked_add(local as u64)
                        .ok_or(StorageError::Overflow)?;
                    let value = *chunk;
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
        let mut cached: Option<ProjectedBlock> = None;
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
                } => {
                    if cached.as_ref().is_none_or(|c| c.key != (generation, block)) {
                        // Drop the previous block before reserving its replacement.
                        drop(cached.take());
                        cached = Some(self.projected_block(
                            generation,
                            block,
                            descriptor,
                            query.columns,
                            &mut diagnostics,
                        )?);
                    }
                    cached
                        .as_ref()
                        .ok_or(StorageError::Corrupt("missing projection cache"))?
                        .row(row, query.columns, self.max_id)?
                }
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
    fn projected_block(
        &self,
        generation_index: usize,
        number: u64,
        block: TimeBlock,
        projection: Projection,
        diagnostics: &mut QueryDiagnostics,
    ) -> Result<ProjectedBlock> {
        let generation = self
            .generations
            .get(generation_index)
            .ok_or(StorageError::Corrupt("invalid projection source"))?;
        let mut checks = open(
            generation,
            "integrity.idx",
            generation.metadata.indexes["integrity"].data_bytes,
            &self.resources,
            diagnostics,
            self.max_id,
        )?;
        let mut expected = [0; 32];
        checks.read(
            number.checked_mul(32).ok_or(StorageError::Overflow)?,
            &mut expected,
        )?;
        drop(checks);
        if expected[28..] != [0; 4] {
            return Err(StorageError::Corrupt(
                "integrity reserved bytes are nonzero",
            ));
        }
        let mut offsets = Vec::new();
        let mut offset_memory = None;
        let mut payload_start = 0;
        let mut payload_size = 0;
        if projection.contains(Column::TradeId) {
            let size = usize::try_from(
                (u64::from(block.count) + 1)
                    .checked_mul(8)
                    .ok_or(StorageError::Overflow)?,
            )
            .map_err(|_| StorageError::Overflow)?;
            offset_memory = Some(self.budget.reserve(size)?);
            offsets = reserve_vec(size)?;
            offsets.resize(size, 0);
            let mut reader = open(
                generation,
                "trade_id.offsets",
                generation.metadata.trade_id_offsets.data_bytes,
                &self.resources,
                diagnostics,
                self.max_id,
            )?;
            reader.read(
                block.start.checked_mul(8).ok_or(StorageError::Overflow)?,
                &mut offsets,
            )?;
            if crc32fast::hash(&offsets) != crc_value(&expected, 6)? {
                return Err(StorageError::Corrupt("ID offset checksum mismatch"));
            }
            let (start, size) = validate_block_offsets(
                &offsets,
                self.max_id,
                generation.metadata.columns["trade_id"].original_bytes,
            )?;
            payload_start = start;
            payload_size = size;
        }
        let mut total = 512usize;
        for (number, _) in COLUMN_NAMES.iter().enumerate() {
            if projection.contains(COLUMNS[number]) {
                let size = if number == 5 {
                    payload_size
                } else {
                    u64::from(block.count) * if number == 4 { 1 } else { 8 }
                };
                total = total
                    .checked_add(usize::try_from(size).map_err(|_| StorageError::Overflow)?)
                    .ok_or(StorageError::Overflow)?;
            }
        }
        let memory = self.budget.reserve(total)?;
        let mut data: [Vec<u8>; 6] = std::array::from_fn(|_| Vec::new());
        for (number, name) in COLUMN_NAMES.iter().enumerate() {
            if !projection.contains(COLUMNS[number]) {
                continue;
            }
            let (start, size) = if number == 5 {
                (payload_start, payload_size)
            } else {
                let width = if number == 4 { 1 } else { 8 };
                (
                    block
                        .start
                        .checked_mul(width)
                        .ok_or(StorageError::Overflow)?,
                    u64::from(block.count) * width,
                )
            };
            let size = usize::try_from(size).map_err(|_| StorageError::Overflow)?;
            data[number] = reserve_vec(size)?;
            data[number].resize(size, 0);
            let mut reader = open(
                generation,
                &format!("{name}.col"),
                generation.metadata.columns[*name].original_bytes,
                &self.resources,
                diagnostics,
                self.max_id,
            )?;
            reader.read(start, &mut data[number])?;
            if crc32fast::hash(&data[number]) != crc_value(&expected, number)? {
                return Err(StorageError::Corrupt("selected column checksum mismatch"));
            }
        }
        Ok(ProjectedBlock {
            execution: if projection.contains(Column::TradeType)
                || projection.contains(Column::SequenceId)
            {
                Some(std::cell::RefCell::new(crate::execution::Reader::open(
                    &generation.directory,
                )?))
            } else {
                None
            },
            key: (generation_index, number),
            first: block.start,
            count: u64::from(block.count),
            data,
            offsets,
            payload_start,
            _memory: memory,
            _offset_memory: offset_memory,
        })
    }
}
const COLUMN_NAMES: [&str; 6] = [
    "exchange_ts",
    "receive_ts",
    "price",
    "quantity",
    "side",
    "trade_id",
];
const COLUMNS: [Column; 6] = [
    Column::ExchangeTs,
    Column::ReceiveTs,
    Column::Price,
    Column::Quantity,
    Column::Side,
    Column::TradeId,
];
fn block_offset(bytes: &[u8], row: usize) -> Result<u64> {
    let start = row.checked_mul(8).ok_or(StorageError::Overflow)?;
    let end = start.checked_add(8).ok_or(StorageError::Overflow)?;
    Ok(u64::from_le_bytes(
        bytes
            .get(start..end)
            .ok_or(StorageError::Corrupt("ID offset outside cached block"))?
            .try_into()
            .map_err(|_| StorageError::Overflow)?,
    ))
}
fn validate_block_offsets(bytes: &[u8], max_id: usize, prefix: u64) -> Result<(u64, u64)> {
    if bytes.len() < 16 || !bytes.len().is_multiple_of(8) {
        return Err(StorageError::Corrupt("invalid cached offset width"));
    }
    let first = block_offset(bytes, 0)?;
    let mut previous = first;
    for i in 1..bytes.len() / 8 {
        let end = block_offset(bytes, i)?;
        if end
            .checked_sub(previous)
            .is_none_or(|n| n == 0 || n > max_id as u64)
            || end > prefix
        {
            return Err(StorageError::Corrupt("invalid cached ID offset range"));
        }
        previous = end;
    }
    Ok((
        first,
        previous.checked_sub(first).ok_or(StorageError::Overflow)?,
    ))
}
struct ProjectedBlock {
    execution: Option<std::cell::RefCell<crate::execution::Reader>>,
    key: (usize, u64),
    first: u64,
    count: u64,
    data: [Vec<u8>; 6],
    offsets: Vec<u8>,
    payload_start: u64,
    _memory: Reservation,
    _offset_memory: Option<Reservation>,
}
impl ProjectedBlock {
    fn row(&self, row: u64, projection: Projection, max_id: usize) -> Result<ProjectedTrade> {
        let local = usize::try_from(
            row.checked_sub(self.first)
                .filter(|n| *n < self.count)
                .ok_or(StorageError::Corrupt("row outside projection cache"))?,
        )
        .map_err(|_| StorageError::Overflow)?;
        let mut result = ProjectedTrade::default();
        if let Some(r) = &self.execution {
            result.execution = r.borrow_mut().read(row)?;
        }
        for (number, column) in COLUMNS.into_iter().enumerate() {
            if !projection.contains(column) {
                continue;
            }
            if column == Column::TradeId {
                let a = block_offset(&self.offsets, local)?;
                let b = block_offset(
                    &self.offsets,
                    local.checked_add(1).ok_or(StorageError::Overflow)?,
                )?;
                let length = b
                    .checked_sub(a)
                    .filter(|n| *n > 0 && *n <= max_id as u64)
                    .ok_or(StorageError::Corrupt("ID length outside configured bound"))?;
                let start = usize::try_from(
                    a.checked_sub(self.payload_start)
                        .ok_or(StorageError::Corrupt("ID before cached payload"))?,
                )
                .map_err(|_| StorageError::Overflow)?;
                let end = start
                    .checked_add(usize::try_from(length).map_err(|_| StorageError::Overflow)?)
                    .ok_or(StorageError::Overflow)?;
                let text = std::str::from_utf8(
                    self.data[5]
                        .get(start..end)
                        .ok_or(StorageError::Corrupt("ID outside cached payload"))?,
                )
                .map_err(|_| StorageError::Corrupt("ID is not UTF-8"))?;
                let mut id = String::new();
                id.try_reserve_exact(text.len())
                    .map_err(|_| StorageError::Allocation)?;
                id.push_str(text);
                result.trade_id = Some(id);
            } else {
                let width = if column == Column::Side { 1 } else { 8 };
                let start = local.checked_mul(width).ok_or(StorageError::Overflow)?;
                let end = start.checked_add(width).ok_or(StorageError::Overflow)?;
                let bytes = self.data[number]
                    .get(start..end)
                    .ok_or(StorageError::Corrupt("value outside cached column"))?;
                if column == Column::Side {
                    result.side = Some(TradeSide::try_from(bytes[0])?);
                    continue;
                }
                let value = i64::from_le_bytes(
                    bytes
                        .try_into()
                        .map_err(|_| StorageError::Corrupt("cached integer width"))?,
                );
                match column {
                    Column::ExchangeTs => result.exchange_ts = Some(value),
                    Column::ReceiveTs => result.receive_ts = Some(value),
                    Column::Price => result.price = Some(value),
                    Column::Quantity => {
                        if value <= 0 {
                            return Err(StorageError::Corrupt("nonpositive quantity"));
                        }
                        result.quantity = Some(value);
                    }
                    _ => {}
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
        execution: if projection.contains(Column::TradeType)
            || projection.contains(Column::SequenceId)
        {
            trade.execution.clone()
        } else {
            Default::default()
        },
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
    #[test]
    fn cached_global_offsets_reject_overflow_decreasing_empty_and_oversized_ids() {
        let encode = |values: &[u64]| {
            values
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            validate_block_offsets(&encode(&[10, 12, 16]), 4, 16).unwrap(),
            (10, 6)
        );
        for (values, bound) in [
            (vec![10, 9], 20),
            (vec![10, 10], 20),
            (vec![0, 5], 20),
            (vec![10, 14], 13),
            (vec![u64::MAX, 0], u64::MAX),
        ] {
            assert!(validate_block_offsets(&encode(&values), 4, bound).is_err());
        }
        assert!(validate_block_offsets(&[0; 8], 4, 20).is_err());
        assert!(validate_block_offsets(&[0; 17], 4, 20).is_err());
    }
    #[test]
    fn cached_rows_preserve_extremes_projection_utf8_and_release_reservations() {
        let budget = MemoryBudget::new(1024);
        let mut data: [Vec<u8>; 6] = std::array::from_fn(|_| Vec::new());
        for (n, values) in [
            (0, [i64::MIN, i64::MAX]),
            (1, [0, -1]),
            (2, [i64::MIN, i64::MAX]),
            (3, [1, i64::MAX]),
        ] {
            data[n] = values.into_iter().flat_map(i64::to_le_bytes).collect();
        }
        data[4] = vec![0, 2];
        data[5] = "ąX".as_bytes().to_vec();
        let mut block = ProjectedBlock {
            execution: None,
            key: (0, 1),
            first: 100,
            count: 2,
            data,
            offsets: [10u64, 12, 13]
                .into_iter()
                .flat_map(u64::to_le_bytes)
                .collect(),
            payload_start: 10,
            _memory: budget.reserve(512).unwrap(),
            _offset_memory: None,
        };
        let first = block.row(100, Projection::ALL, 256).unwrap();
        assert_eq!(first.price, Some(i64::MIN));
        assert_eq!(first.trade_id.as_deref(), Some("ą"));
        let second = block.row(101, Projection::ALL, 256).unwrap();
        assert_eq!(second.quantity, Some(i64::MAX));
        assert_eq!(second.side, Some(TradeSide::Unknown));
        let price = block
            .row(100, Projection::new(&[Column::Price]).unwrap(), 256)
            .unwrap();
        assert_eq!(price.trade_id, None);
        assert!(block.row(99, Projection::ALL, 256).is_err());
        assert!(block.row(102, Projection::ALL, 256).is_err());
        block.data[3][..8].copy_from_slice(&0i64.to_le_bytes());
        assert!(
            block
                .row(100, Projection::new(&[Column::Quantity]).unwrap(), 256)
                .is_err()
        );
        block.data[5][0] = 0xff;
        assert!(
            block
                .row(100, Projection::new(&[Column::TradeId]).unwrap(), 256)
                .is_err()
        );
        drop(block);
        assert_eq!(budget.used(), 0);
    }
    #[test]
    fn projection_cache_is_block_bounded_per_scan_and_rechecks_later_queries() {
        #[derive(serde::Deserialize)]
        struct Defaults {
            storage: crate::StorageConfig,
            datasets: Datasets,
        }
        #[derive(serde::Deserialize)]
        struct Datasets {
            trades: crate::TradesConfig,
        }
        let root = tempfile::tempdir().unwrap();
        let defaults: Defaults =
            toml::from_str(include_str!("../../../configs/default.toml")).unwrap();
        let mut config = crate::EngineConfig {
            storage: defaults.storage,
            trades: defaults.datasets.trades,
            max_batch_rows: 1000,
            queue_capacity: 8,
        };
        config.storage.data_dir = root.path().to_str().unwrap().into();
        config.storage.memory_budget_mb = 32;
        config.storage.maintenance_memory_reserve_mb = 12;
        config.storage.max_active_buffers = 2;
        config.trades.compression.enabled = false;
        config.trades.retention.enabled = false;
        config.trades.segment.block_rows = 128;
        config.trades.buffer.max_rows = 256;
        config.trades.buffer.max_size_mb = 1;
        let engine = crate::StorageEngine::open(config).unwrap();
        let id = "019b2a1c-7f10-7000-8000-123456789abc".parse().unwrap();
        engine
            .register_instrument(market_types::InstrumentMetadata {
                uuid: id,
                price_scale: market_types::Scale::new(0).unwrap(),
                quantity_scale: market_types::Scale::new(0).unwrap(),
            })
            .unwrap();
        let rows = (0..256)
            .map(|i| {
                Trade::new(
                    market_types::Timestamp(i),
                    market_types::Timestamp(-i),
                    market_types::FixedPoint(i),
                    market_types::FixedPoint(1),
                    TradeSide::Buy,
                    format!("{i:0200}"),
                    256,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        engine.append_trades(id, &rows).unwrap();
        engine.seal(id).unwrap();
        let mut query = Query {
            from: 0,
            to: 256,
            columns: Projection::ALL,
            limit: 128,
            max_bytes: 1_048_576,
            cursor: None,
        };
        let page = engine.scan_trades(id, query.clone()).unwrap();
        assert_eq!(page.rows.len(), 128);
        assert!(page.diagnostics.mapped_opens <= 16);
        drop(page);
        let stats = engine.stats().unwrap();
        let available = stats.foreground_limit_bytes
            - (stats.managed_memory_bytes - stats.maintenance_reserved_bytes)
            - 2 * 65_536;
        let hold = engine.reserve_memory(available - 40_960).unwrap();
        query.limit = 1;
        assert!(matches!(
            engine.scan_trades(id, query.clone()),
            Err(StorageError::Limit(_))
        ));
        drop(hold);
        query.limit = 256;
        let page = engine.scan_trades(id, query.clone()).unwrap();
        assert_eq!(page.rows.last().unwrap().price, Some(255));
        assert!(page.diagnostics.mapped_opens <= 24);
        drop(page);
        let segment = root.path().join(format!(
            "datasets/trades/layout_v1/{id}/1970-01-01T00-00-00Z/000001"
        ));
        let selected = std::fs::read_to_string(segment.join("CURRENT")).unwrap();
        let price = segment.join(selected.trim()).join("price.col");
        let mut bytes = std::fs::read(&price).unwrap();
        bytes[0] ^= 1;
        std::fs::write(price, bytes).unwrap();
        assert!(matches!(
            engine.scan_trades(id, query),
            Err(StorageError::Corrupt(_))
        ));
        engine.shutdown().unwrap();
    }
}
