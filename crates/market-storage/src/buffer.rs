use crate::{Result, StorageError};
use market_types::{FixedPoint, Timestamp, Trade, TradeSide};

/// Struct-of-arrays storage with one concatenated UTF-8 payload and N+1 offsets.
/// Capacity is reserved once, within the supplied byte ceiling. Push never grows it.
pub struct ColumnBuffer {
    pub(crate) exchange_ts: Vec<i64>,
    pub(crate) receive_ts: Vec<i64>,
    pub(crate) price: Vec<i64>,
    pub(crate) quantity: Vec<i64>,
    pub(crate) side: Vec<u8>,
    pub(crate) trade_ids: Vec<u8>,
    pub(crate) offsets: Vec<u64>,
    pub(crate) executions: std::collections::BTreeMap<usize, market_types::Execution>,
    label_bytes: usize,
    row_capacity: usize,
    payload_capacity: usize,
    max_id_bytes: usize,
}

fn reserved<T>(capacity: usize) -> Result<Vec<T>> {
    let mut values = Vec::new();
    values
        .try_reserve_exact(capacity)
        .map_err(|_| StorageError::Allocation)?;
    Ok(values)
}

impl ColumnBuffer {
    pub fn new(max_rows: usize, max_bytes: usize, max_id_bytes: usize) -> Result<Self> {
        let minimum = max_id_bytes.checked_add(49).ok_or(StorageError::Overflow)?;
        if max_rows == 0 || max_id_bytes == 0 || max_bytes < minimum {
            return Err(StorageError::Invalid(
                "buffer must fit one maximum-size record and its offsets",
            ));
        }
        // Reserve room for at least one maximum-size ID, as well as one byte per
        // row at the row ceiling. Byte pressure may stop writes before max_rows.
        let row_capacity = max_rows
            .min((max_bytes - 8) / 42)
            .min((max_bytes - 8 - max_id_bytes) / 41);
        let fixed_bytes = row_capacity
            .checked_mul(41)
            .and_then(|n| n.checked_add(8))
            .ok_or(StorageError::Overflow)?;
        let payload_capacity = (max_bytes - fixed_bytes).min(
            row_capacity
                .checked_mul(max_id_bytes)
                .ok_or(StorageError::Overflow)?,
        );
        let mut value = Self {
            exchange_ts: reserved(row_capacity)?,
            receive_ts: reserved(row_capacity)?,
            price: reserved(row_capacity)?,
            quantity: reserved(row_capacity)?,
            side: reserved(row_capacity)?,
            trade_ids: reserved(payload_capacity)?,
            offsets: reserved(row_capacity.checked_add(1).ok_or(StorageError::Overflow)?)?,
            executions: Default::default(),
            label_bytes: 0,
            row_capacity,
            payload_capacity,
            max_id_bytes,
        };
        value.offsets.push(0);
        if value.allocated_bytes()? > max_bytes {
            return Err(StorageError::Limit(
                "allocator capacity exceeds buffer ceiling",
            ));
        }
        Ok(value)
    }
    pub(crate) fn can_accept(&self, trade: &Trade) -> bool {
        trade.trade_id().len() <= self.max_id_bytes
            && self.len() < self.row_capacity
            && self
                .trade_ids
                .len()
                .checked_add(trade.trade_id().len())
                .is_some_and(|n| n <= self.payload_capacity)
    }
    pub(crate) fn full(&self) -> bool {
        self.len() == self.row_capacity || self.trade_ids.len() == self.payload_capacity
    }
    pub(crate) fn logical_bytes(&self) -> Result<u64> {
        (self.len() as u64)
            .checked_mul(63)
            .and_then(|n| n.checked_add((self.trade_ids.len() + self.label_bytes) as u64))
            .ok_or(StorageError::Overflow)
    }
    pub(crate) fn clear(&mut self) {
        self.exchange_ts.clear();
        self.receive_ts.clear();
        self.price.clear();
        self.quantity.clear();
        self.executions.clear();
        self.label_bytes = 0;
        self.side.clear();
        self.trade_ids.clear();
        self.offsets.clear();
        self.offsets.push(0);
    }
    pub fn len(&self) -> usize {
        self.side.len()
    }
    pub fn is_empty(&self) -> bool {
        self.side.is_empty()
    }
    pub fn max_trade_id_bytes(&self) -> usize {
        self.max_id_bytes
    }
    pub fn allocated_bytes(&self) -> Result<usize> {
        [
            self.exchange_ts.capacity(),
            self.receive_ts.capacity(),
            self.price.capacity(),
            self.quantity.capacity(),
            self.offsets.capacity(),
        ]
        .into_iter()
        .try_fold(0usize, |total, n| {
            total
                .checked_add(n.checked_mul(8).ok_or(StorageError::Overflow)?)
                .ok_or(StorageError::Overflow)
        })?
        .checked_add(self.side.capacity())
        .and_then(|n| n.checked_add(self.trade_ids.capacity()))
        .ok_or(StorageError::Overflow)
    }
    pub fn push(&mut self, trade: &Trade) -> Result<()> {
        let payload_end = self
            .trade_ids
            .len()
            .checked_add(trade.trade_id().len())
            .ok_or(StorageError::Overflow)?;
        if trade.trade_id().len() > self.max_id_bytes {
            return Err(StorageError::Limit("trade ID exceeds buffer record limit"));
        }
        if self.len() >= self.row_capacity || payload_end > self.payload_capacity {
            return Err(StorageError::Limit("column buffer is full"));
        }
        let end = u64::try_from(payload_end).map_err(|_| StorageError::Overflow)?;
        // Every fallible check precedes the first mutation. Reserved vectors cannot grow here.
        if trade.execution != Default::default() {
            self.label_bytes += trade.execution.trade_type.raw().len();
            self.executions.insert(self.len(), trade.execution.clone());
        }
        self.exchange_ts.push(trade.exchange_ts().0);
        self.receive_ts.push(trade.receive_ts().0);
        self.price.push(trade.price().0);
        self.quantity.push(trade.quantity().0);
        self.side.push(trade.side() as u8);
        self.trade_ids
            .extend_from_slice(trade.trade_id().as_bytes());
        self.offsets.push(end);
        Ok(())
    }
    pub fn trade(&self, row: usize) -> Result<Trade> {
        if row >= self.len() {
            return Err(StorageError::Invalid("row is outside buffer"));
        }
        let start = usize::try_from(self.offsets[row]).map_err(|_| StorageError::Overflow)?;
        let end = usize::try_from(self.offsets[row + 1]).map_err(|_| StorageError::Overflow)?;
        let id = std::str::from_utf8(&self.trade_ids[start..end])
            .map_err(|_| StorageError::Corrupt("invalid UTF-8 in buffer"))?;
        let mut owned_id = String::new();
        owned_id
            .try_reserve_exact(id.len())
            .map_err(|_| StorageError::Allocation)?;
        owned_id.push_str(id);
        Ok(Trade::new(
            Timestamp(self.exchange_ts[row]),
            Timestamp(self.receive_ts[row]),
            FixedPoint(self.price[row]),
            FixedPoint(self.quantity[row]),
            TradeSide::try_from(self.side[row])?,
            owned_id,
            self.max_id_bytes,
        )?
        .with_execution(self.executions.get(&row).cloned().unwrap_or_default()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trade(id: &str) -> Trade {
        Trade::new(
            Timestamp(i64::MIN),
            Timestamp(i64::MAX),
            FixedPoint(-12),
            FixedPoint(1),
            TradeSide::Unknown,
            id.into(),
            256,
        )
        .unwrap()
    }

    #[test]
    fn empty_buffer_has_exactly_one_zero_offset() {
        let buffer = ColumnBuffer::new(4, 1024, 256).unwrap();
        assert!(buffer.is_empty());
        assert_eq!(buffer.len(), 0);
        assert_eq!(buffer.offsets, [0]);
        assert!(buffer.exchange_ts.is_empty() && buffer.receive_ts.is_empty());
        assert!(buffer.price.is_empty() && buffer.quantity.is_empty());
        assert!(buffer.trade_ids.is_empty());
        assert_eq!(buffer.max_trade_id_bytes(), 256);
        assert!(matches!(buffer.trade(0), Err(StorageError::Invalid(_))));
    }

    #[test]
    fn unicode_ids_share_global_byte_offsets_and_keep_every_column_aligned() {
        let mut buffer = ColumnBuffer::new(3, 1024, 256).unwrap();
        let rows = [trade("ą"), trade("🦀"), trade("x")];
        for row in &rows {
            buffer.push(row).unwrap();
        }
        assert_eq!(buffer.offsets, [0, 2, 6, 7]);
        assert_eq!(buffer.trade_ids, "ą🦀x".as_bytes());
        assert_eq!(buffer.exchange_ts, [i64::MIN; 3]);
        assert_eq!(buffer.receive_ts, [i64::MAX; 3]);
        assert_eq!(buffer.price, [-12; 3]);
        assert_eq!(buffer.quantity, [1; 3]);
        assert_eq!(buffer.side, [2; 3]);
        for (index, row) in rows.iter().enumerate() {
            assert_eq!(buffer.trade(index).unwrap(), *row);
        }
    }

    #[test]
    fn row_and_payload_exhaustion_do_not_change_any_column_or_capacity() {
        for (max_rows, bytes, max_id, id) in [(1, 100, 10, "x"), (2, 100, 10, "0123456789")] {
            let mut buffer = ColumnBuffer::new(max_rows, bytes, max_id).unwrap();
            let capacity = buffer.allocated_bytes().unwrap();
            buffer.push(&trade(id)).unwrap();
            let offsets = buffer.offsets.clone();
            let payload = buffer.trade_ids.clone();
            assert!(matches!(
                buffer.push(&trade("y")),
                Err(StorageError::Limit(_))
            ));
            assert_eq!(buffer.trade(0).unwrap(), trade(id));
            assert_eq!(buffer.offsets, offsets);
            assert_eq!(buffer.trade_ids, payload);
            assert_eq!(buffer.len(), 1);
            assert_eq!(buffer.exchange_ts.len(), 1);
            assert_eq!(buffer.receive_ts.len(), 1);
            assert_eq!(buffer.price.len(), 1);
            assert_eq!(buffer.quantity.len(), 1);
            assert_eq!(buffer.allocated_bytes().unwrap(), capacity);
        }
    }

    #[test]
    fn record_limit_is_in_bytes_and_is_checked_before_mutation() {
        let mut buffer = ColumnBuffer::new(2, 100, 1).unwrap();
        assert!(matches!(
            buffer.push(&trade("ą")),
            Err(StorageError::Limit(_))
        ));
        assert!(buffer.is_empty());
        assert_eq!(buffer.offsets, [0]);
        buffer.push(&trade("a")).unwrap();
        assert_eq!(buffer.trade(0).unwrap(), trade("a"));
    }

    #[test]
    fn minimum_budget_fits_a_maximum_record_and_rejects_one_byte_less() {
        let mut buffer = ColumnBuffer::new(usize::MAX, 305, 256).unwrap();
        assert!(buffer.allocated_bytes().unwrap() <= 305);
        buffer.push(&trade(&"x".repeat(256))).unwrap();
        assert_eq!(buffer.trade(0).unwrap().trade_id().len(), 256);
        assert!(matches!(
            ColumnBuffer::new(1, 304, 256),
            Err(StorageError::Invalid(_))
        ));
        assert!(matches!(
            ColumnBuffer::new(0, 305, 256),
            Err(StorageError::Invalid(_))
        ));
        assert!(matches!(
            ColumnBuffer::new(1, 305, 0),
            Err(StorageError::Invalid(_))
        ));
    }

    #[test]
    fn size_overflow_and_impossible_allocation_return_typed_errors() {
        assert!(matches!(
            ColumnBuffer::new(1, usize::MAX, usize::MAX),
            Err(StorageError::Overflow)
        ));
        assert!(matches!(
            reserved::<u64>(usize::MAX),
            Err(StorageError::Allocation)
        ));
    }
}
