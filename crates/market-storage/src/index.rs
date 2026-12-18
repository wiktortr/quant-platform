//! The v1 block records required by the flush protocol; query indexing is M4.
use crate::{Result, StorageError, buffer::ColumnBuffer};
use crc32fast::Hasher;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TimeBlock {
    pub min: i64,
    pub max: i64,
    pub start: u64,
    pub count: u32,
}
impl TimeBlock {
    pub(crate) fn encode(self) -> [u8; 32] {
        let mut bytes = [0; 32];
        bytes[..8].copy_from_slice(&self.min.to_le_bytes());
        bytes[8..16].copy_from_slice(&self.max.to_le_bytes());
        bytes[16..24].copy_from_slice(&self.start.to_le_bytes());
        bytes[24..28].copy_from_slice(&self.count.to_le_bytes());
        bytes
    }
    pub(crate) fn decode(bytes: [u8; 32]) -> Result<Self> {
        let min = i64::from_le_bytes(bytes[..8].try_into().map_err(|_| StorageError::Overflow)?);
        let max = i64::from_le_bytes(
            bytes[8..16]
                .try_into()
                .map_err(|_| StorageError::Overflow)?,
        );
        let start = u64::from_le_bytes(
            bytes[16..24]
                .try_into()
                .map_err(|_| StorageError::Overflow)?,
        );
        let count = u32::from_le_bytes(
            bytes[24..28]
                .try_into()
                .map_err(|_| StorageError::Overflow)?,
        );
        if min > max || count == 0 || bytes[28..] != [0; 4] {
            return Err(StorageError::Corrupt("malformed time block"));
        }
        Ok(Self {
            min,
            max,
            start,
            count,
        })
    }
}
pub(crate) fn extrema(values: &[i64]) -> Result<(i64, i64)> {
    let min = values
        .iter()
        .copied()
        .min()
        .ok_or(StorageError::Invalid("empty block"))?;
    let max = values
        .iter()
        .copied()
        .max()
        .ok_or(StorageError::Invalid("empty block"))?;
    Ok((min, max))
}
pub(crate) fn block(buffer: &ColumnBuffer, from: usize, to: usize, rows: u64) -> Result<TimeBlock> {
    let (min, max) = extrema(
        buffer
            .exchange_ts
            .get(from..to)
            .ok_or(StorageError::Invalid("block range"))?,
    )?;
    Ok(TimeBlock {
        min,
        max,
        start: rows
            .checked_add(from as u64)
            .ok_or(StorageError::Overflow)?,
        count: u32::try_from(to - from).map_err(|_| StorageError::Overflow)?,
    })
}
pub(crate) fn checksums(
    buffer: &ColumnBuffer,
    from: usize,
    to: usize,
    payload_base: u64,
) -> Result<[u8; 32]> {
    let mut values = [0u32; 7];
    for (out, column) in values[..4].iter_mut().zip([
        &buffer.exchange_ts,
        &buffer.receive_ts,
        &buffer.price,
        &buffer.quantity,
    ]) {
        let mut hash = Hasher::new();
        for value in &column[from..to] {
            hash.update(&value.to_le_bytes());
        }
        *out = hash.finalize();
    }
    values[4] = crc32fast::hash(&buffer.side[from..to]);
    let start = usize::try_from(buffer.offsets[from]).map_err(|_| StorageError::Overflow)?;
    let end = usize::try_from(buffer.offsets[to]).map_err(|_| StorageError::Overflow)?;
    values[5] = crc32fast::hash(&buffer.trade_ids[start..end]);
    let mut hash = Hasher::new();
    for offset in &buffer.offsets[from..=to] {
        hash.update(
            &payload_base
                .checked_add(*offset)
                .ok_or(StorageError::Overflow)?
                .to_le_bytes(),
        );
    }
    values[6] = hash.finalize();
    let mut bytes = [0u8; 32];
    for (value, chunk) in values
        .iter()
        .zip(bytes[..28].as_chunks_mut::<4>().0.iter_mut())
    {
        chunk.copy_from_slice(&value.to_le_bytes());
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use market_types::{FixedPoint, Timestamp, Trade, TradeSide};
    #[test]
    fn time_record_encoding_is_exact_and_validates_reserved_bytes() {
        let block = TimeBlock {
            min: -2,
            max: 3,
            start: 17,
            count: 2,
        };
        let mut bytes = block.encode();
        assert_eq!(&bytes[..8], &(-2i64).to_le_bytes());
        assert_eq!(&bytes[16..24], &17u64.to_le_bytes());
        assert_eq!(TimeBlock::decode(bytes).unwrap(), block);
        bytes[28] = 1;
        assert!(TimeBlock::decode(bytes).is_err());
        assert!(TimeBlock::decode(TimeBlock { count: 0, ..block }.encode()).is_err());
        assert!(TimeBlock::decode(TimeBlock { min: 4, ..block }.encode()).is_err());
    }
    #[test]
    fn integrity_uses_ieee_crc_and_global_offset_bytes() {
        assert_eq!(crc32fast::hash(b"123456789"), 0xcbf4_3926);
        let mut buffer = ColumnBuffer::new(1, 100, 8).unwrap();
        buffer
            .push(
                &Trade::new(
                    Timestamp(-1),
                    Timestamp(0),
                    FixedPoint(2),
                    FixedPoint(1),
                    TradeSide::Sell,
                    "ab".into(),
                    8,
                )
                .unwrap(),
            )
            .unwrap();
        let bytes = checksums(&buffer, 0, 1, 10).unwrap();
        assert_eq!(&bytes[20..24], &crc32fast::hash(b"ab").to_le_bytes());
        let offsets: Vec<_> = [10u64, 12].into_iter().flat_map(u64::to_le_bytes).collect();
        assert_eq!(&bytes[24..28], &crc32fast::hash(&offsets).to_le_bytes());
        assert_eq!(&bytes[28..], &[0; 4]);
        assert!(checksums(&buffer, 0, 1, u64::MAX).is_err());
        assert!(extrema(&[]).is_err());
    }
}
