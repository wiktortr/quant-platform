use crate::{Result, StorageError, filesystem};
use market_types::{FixedPoint, Timestamp, Trade, TradeSide};
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::Path,
};

/// A bounded decoder of a complete raw column set, not an engine query reader.
/// The caller supplies the row count; it must not be inferred from just one column.
/// Uses seven file handles and allocates at most one configured trade ID per read.
pub struct RawColumnReader {
    execution: Option<crate::execution::Reader>,
    fixed: [File; 4],
    side: File,
    payload: File,
    offsets: File,
    rows: u64,
    payload_bytes: u64,
    max_id_bytes: usize,
    next_row: u64,
}
fn read_u64(file: &mut File) -> Result<u64> {
    let mut bytes = [0; 8];
    file.read_exact(&mut bytes)?;
    Ok(u64::from_le_bytes(bytes))
}
fn expected_file(path: &Path, expected: u64) -> Result<File> {
    let file = filesystem::open_regular(path)?;
    if file.metadata()?.len() != expected {
        return Err(StorageError::Corrupt(
            "column length disagrees with row count",
        ));
    }
    Ok(file)
}
impl RawColumnReader {
    pub fn open(directory: &Path, rows: u64, max_id_bytes: usize) -> Result<Self> {
        Self::open_inner(directory, rows, max_id_bytes, None)
    }
    /// Decode only the pinned metadata prefix, ignoring uncommitted physical tails.
    /// The caller must validate integrity indexes before trusting this snapshot.
    pub fn open_committed(
        directory: &Path,
        metadata: &crate::segment::SegmentMetadata,
        max_id_bytes: usize,
    ) -> Result<Self> {
        metadata.validate()?;
        if metadata.codec != "none" {
            return Err(StorageError::Invalid("raw reader requires raw columns"));
        }
        Self::open_inner(
            directory,
            metadata.committed_rows,
            max_id_bytes,
            Some(metadata.columns["trade_id"].data_bytes),
        )
    }
    fn open_inner(
        directory: &Path,
        rows: u64,
        max_id_bytes: usize,
        prefix: Option<u64>,
    ) -> Result<Self> {
        if max_id_bytes == 0 {
            return Err(StorageError::Invalid("trade ID limit must be positive"));
        }
        filesystem::directory(directory)?;
        let fixed_bytes = rows.checked_mul(8).ok_or(StorageError::Overflow)?;
        let offset_bytes = rows
            .checked_add(1)
            .and_then(|n| n.checked_mul(8))
            .ok_or(StorageError::Overflow)?;
        let open = |name: &str, bytes: u64| -> Result<File> {
            if prefix.is_none() {
                return expected_file(&directory.join(name), bytes);
            }
            let file = filesystem::open_regular(&directory.join(name))?;
            if file.metadata()?.len() < bytes {
                return Err(StorageError::Corrupt("committed column is truncated"));
            }
            Ok(file)
        };
        let fixed = [
            open("exchange_ts.col", fixed_bytes)?,
            open("receive_ts.col", fixed_bytes)?,
            open("price.col", fixed_bytes)?,
            open("quantity.col", fixed_bytes)?,
        ];
        let side = open("side.col", rows)?;
        let payload = filesystem::open_regular(&directory.join("trade_id.col"))?;
        let physical_payload = payload.metadata()?.len();
        let payload_bytes = prefix.unwrap_or(physical_payload);
        if payload_bytes > physical_payload {
            return Err(StorageError::Corrupt("committed ID payload is truncated"));
        }
        let max_payload = rows
            .checked_mul(u64::try_from(max_id_bytes).map_err(|_| StorageError::Overflow)?)
            .ok_or(StorageError::Overflow)?;
        if payload_bytes < rows || payload_bytes > max_payload {
            return Err(StorageError::Corrupt(
                "trade ID payload outside record limits",
            ));
        }
        let mut offsets = open("trade_id.offsets", offset_bytes)?;
        if read_u64(&mut offsets)? != 0 {
            return Err(StorageError::Corrupt("first trade ID offset is not zero"));
        }
        // Validate every offset before exposing the decoder, without loading an index into RAM.
        let mut previous = 0;
        for _ in 0..rows {
            let end = read_u64(&mut offsets)?;
            if end <= previous || end > payload_bytes || end - previous > max_id_bytes as u64 {
                return Err(StorageError::Corrupt("invalid trade ID offset range"));
            }
            previous = end;
        }
        if previous != payload_bytes {
            return Err(StorageError::Corrupt(
                "last offset does not cover trade ID payload",
            ));
        }
        Ok(Self {
            execution: if prefix.is_some() || directory.join("execution.idx").try_exists()? {
                Some(crate::execution::Reader::open(directory)?)
            } else {
                None
            },
            fixed,
            side,
            payload,
            offsets,
            rows,
            payload_bytes,
            max_id_bytes,
            next_row: 0,
        })
    }
    pub fn row_count(&self) -> u64 {
        self.rows
    }
    pub fn read_row(&mut self, row: u64) -> Result<Trade> {
        if row >= self.rows {
            return Err(StorageError::Invalid("row is outside raw columns"));
        }
        let byte_offset = row.checked_mul(8).ok_or(StorageError::Overflow)?;
        let mut values = [0i64; 4];
        for (file, value) in self.fixed.iter_mut().zip(values.iter_mut()) {
            file.seek(SeekFrom::Start(byte_offset))?;
            let mut bytes = [0; 8];
            file.read_exact(&mut bytes)?;
            *value = i64::from_le_bytes(bytes);
        }
        self.side.seek(SeekFrom::Start(row))?;
        let mut side = [0];
        self.side.read_exact(&mut side)?;
        self.offsets.seek(SeekFrom::Start(byte_offset))?;
        let start = read_u64(&mut self.offsets)?;
        let end = read_u64(&mut self.offsets)?;
        let length = end
            .checked_sub(start)
            .filter(|n| *n > 0 && *n <= self.max_id_bytes as u64)
            .ok_or(StorageError::Corrupt("invalid trade ID offset length"))?;
        if end > self.payload_bytes {
            return Err(StorageError::Corrupt("trade ID offset exceeds payload"));
        }
        let length = usize::try_from(length).map_err(|_| StorageError::Overflow)?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(length)
            .map_err(|_| StorageError::Allocation)?;
        bytes.resize(length, 0);
        self.payload.seek(SeekFrom::Start(start))?;
        self.payload.read_exact(&mut bytes)?;
        let id =
            String::from_utf8(bytes).map_err(|_| StorageError::Corrupt("trade ID is not UTF-8"))?;
        Ok(Trade::new(
            Timestamp(values[0]),
            Timestamp(values[1]),
            FixedPoint(values[2]),
            FixedPoint(values[3]),
            TradeSide::try_from(side[0])?,
            id,
            self.max_id_bytes,
        )?
        .with_execution(match &mut self.execution {
            Some(e) => e.read(row)?,
            None => Default::default(),
        }))
    }
    pub fn next_trade(&mut self) -> Result<Option<Trade>> {
        if self.next_row == self.rows {
            return Ok(None);
        }
        let trade = self.read_row(self.next_row)?;
        self.next_row = self.next_row.checked_add(1).ok_or(StorageError::Overflow)?;
        Ok(Some(trade))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::{TempDir, tempdir};

    fn fixture() -> TempDir {
        let root = tempdir().unwrap();
        for (name, values) in [
            ("exchange_ts.col", [i64::MIN, i64::MAX]),
            ("receive_ts.col", [0, -1]),
            ("price.col", [-1, 0]),
            ("quantity.col", [i64::MAX, 1]),
        ] {
            fs::write(
                root.path().join(name),
                values
                    .into_iter()
                    .flat_map(i64::to_le_bytes)
                    .collect::<Vec<_>>(),
            )
            .unwrap();
        }
        fs::write(root.path().join("side.col"), [0, 2]).unwrap();
        fs::write(root.path().join("trade_id.col"), "ąx").unwrap();
        offsets(root.path(), [0, 2, 3]);
        root
    }
    fn offsets(path: &Path, values: [u64; 3]) {
        fs::write(
            path.join("trade_id.offsets"),
            values
                .into_iter()
                .flat_map(u64::to_le_bytes)
                .collect::<Vec<_>>(),
        )
        .unwrap();
    }

    #[test]
    fn offset_scalar_decoder_uses_little_endian_and_reports_short_reads() {
        let root = tempdir().unwrap();
        let path = root.path().join("offsets");
        fs::write(&path, [8, 7, 6, 5, 4, 3, 2, 1]).unwrap();
        assert_eq!(
            read_u64(&mut File::open(&path).unwrap()).unwrap(),
            0x0102_0304_0506_0708
        );
        fs::write(&path, [0; 7]).unwrap();
        assert!(
            matches!(read_u64(&mut File::open(path).unwrap()), Err(StorageError::Io(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof)
        );
    }

    #[test]
    fn expected_file_checks_exact_length_and_regular_file_type() {
        let root = tempdir().unwrap();
        let path = root.path().join("column");
        fs::write(&path, [0; 8]).unwrap();
        assert!(expected_file(&path, 8).is_ok());
        for expected in [0, 7, 9] {
            assert!(matches!(
                expected_file(&path, expected),
                Err(StorageError::Corrupt(_))
            ));
        }
        assert!(matches!(
            expected_file(root.path(), 8),
            Err(StorageError::Corrupt(_))
        ));
    }

    #[test]
    fn random_access_does_not_change_sequential_position_and_decodes_golden_bytes() {
        let root = fixture();
        let mut reader = RawColumnReader::open(root.path(), 2, 2).unwrap();
        assert_eq!(reader.row_count(), 2);
        let second = reader.read_row(1).unwrap();
        assert_eq!(second.exchange_ts(), Timestamp(i64::MAX));
        assert_eq!(second.receive_ts(), Timestamp(-1));
        assert_eq!(second.side(), TradeSide::Unknown);
        assert_eq!(second.trade_id(), "x");
        let first = reader.next_trade().unwrap().unwrap();
        assert_eq!(first.exchange_ts(), Timestamp(i64::MIN));
        assert_eq!(first.price(), FixedPoint(-1));
        assert_eq!(first.quantity(), FixedPoint(i64::MAX));
        assert_eq!(first.trade_id(), "ą");
        assert_eq!(reader.next_trade().unwrap(), Some(second));
        assert_eq!(reader.next_trade().unwrap(), None);
        assert_eq!(reader.next_trade().unwrap(), None);
        assert!(matches!(
            reader.read_row(u64::MAX),
            Err(StorageError::Invalid(_))
        ));
    }

    #[test]
    fn open_validates_every_offset_and_complete_payload_coverage() {
        for values in [[1, 2, 3], [0, 0, 3], [0, 3, 3], [0, 3, 4], [0, 2, 2]] {
            let root = fixture();
            offsets(root.path(), values);
            assert!(
                matches!(
                    RawColumnReader::open(root.path(), 2, 2),
                    Err(StorageError::Corrupt(_))
                ),
                "{values:?}"
            );
        }
        let root = fixture();
        assert!(matches!(
            RawColumnReader::open(root.path(), u64::MAX, 2),
            Err(StorageError::Overflow)
        ));
        assert!(matches!(
            RawColumnReader::open(root.path(), 2, 0),
            Err(StorageError::Invalid(_))
        ));
    }

    #[test]
    fn row_read_rechecks_offsets_and_does_not_advance_after_an_error() {
        for values in [[2, 1, 3], [0, 0, 3], [0, u64::MAX, 3], [3, 4, 3]] {
            let root = fixture();
            let mut reader = RawColumnReader::open(root.path(), 2, 2).unwrap();
            offsets(root.path(), values);
            assert!(matches!(reader.next_trade(), Err(StorageError::Corrupt(_))));
            assert_eq!(reader.next_row, 0);
            assert!(reader.next_trade().is_err());
            assert_eq!(reader.next_row, 0);
        }
    }

    #[test]
    fn invalid_values_fail_instead_of_skipping_a_record() {
        for (name, bytes) in [
            ("trade_id.col", vec![0xff, 0xff, b'x']),
            ("side.col", vec![3, 2]),
            (
                "quantity.col",
                [0i64, 1].into_iter().flat_map(i64::to_le_bytes).collect(),
            ),
        ] {
            let root = fixture();
            fs::write(root.path().join(name), bytes).unwrap();
            let mut reader = RawColumnReader::open(root.path(), 2, 2).unwrap();
            assert!(reader.next_trade().is_err());
            assert_eq!(reader.next_row, 0);
        }
    }
}
