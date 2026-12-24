use crate::{Result, buffer::ColumnBuffer, filesystem};
use std::{fs::File, io::Write, path::Path};

/// Write one buffer to new raw files in an unpublished directory. Never overwrite.
/// Failure can leave partial files: the caller must discard the staging generation.
/// No metadata boundary is advanced and no durability acknowledgement is provided.
pub fn write_raw_columns(directory: &Path, buffer: &ColumnBuffer) -> Result<()> {
    filesystem::directory(directory)?;
    for (name, values) in [
        ("exchange_ts.col", &buffer.exchange_ts),
        ("receive_ts.col", &buffer.receive_ts),
        ("price.col", &buffer.price),
        ("quantity.col", &buffer.quantity),
    ] {
        let mut file = File::create_new(directory.join(name))?;
        for value in values {
            file.write_all(&value.to_le_bytes())?;
        }
    }
    File::create_new(directory.join("side.col"))?.write_all(&buffer.side)?;
    File::create_new(directory.join("trade_id.col"))?.write_all(&buffer.trade_ids)?;
    let mut offsets = File::create_new(directory.join("trade_id.offsets"))?;
    for offset in &buffer.offsets {
        offsets.write_all(&offset.to_le_bytes())?;
    }
    crate::execution::write(directory, buffer, 0, true, false)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StorageError;
    use market_types::{FixedPoint, Timestamp, Trade, TradeSide};
    use std::fs;
    use tempfile::tempdir;

    #[test]
    fn raw_writer_emits_only_payloads_and_global_offsets() {
        let root = tempdir().unwrap();
        let mut buffer = ColumnBuffer::new(2, 1024, 8).unwrap();
        for (timestamp, id, side) in [
            (i64::MIN, "ą", TradeSide::Sell),
            (i64::MAX, "x", TradeSide::Unknown),
        ] {
            buffer
                .push(
                    &Trade::new(
                        Timestamp(timestamp),
                        Timestamp(-1),
                        FixedPoint(i64::MIN),
                        FixedPoint(i64::MAX),
                        side,
                        id.into(),
                        8,
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        write_raw_columns(root.path(), &buffer).unwrap();
        assert_eq!(
            fs::read(root.path().join("exchange_ts.col")).unwrap(),
            [i64::MIN, i64::MAX]
                .into_iter()
                .flat_map(i64::to_le_bytes)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            fs::read(root.path().join("receive_ts.col")).unwrap(),
            [-1i64; 2]
                .into_iter()
                .flat_map(i64::to_le_bytes)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            fs::read(root.path().join("price.col")).unwrap(),
            [i64::MIN; 2]
                .into_iter()
                .flat_map(i64::to_le_bytes)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            fs::read(root.path().join("quantity.col")).unwrap(),
            [i64::MAX; 2]
                .into_iter()
                .flat_map(i64::to_le_bytes)
                .collect::<Vec<_>>()
        );
        assert_eq!(fs::read(root.path().join("side.col")).unwrap(), [1, 2]);
        assert_eq!(
            fs::read(root.path().join("trade_id.col")).unwrap(),
            "ąx".as_bytes()
        );
        assert_eq!(
            fs::read(root.path().join("trade_id.offsets")).unwrap(),
            [0u64, 2, 3]
                .into_iter()
                .flat_map(u64::to_le_bytes)
                .collect::<Vec<_>>()
        );
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 13);
    }

    #[test]
    fn existing_files_are_preserved_at_every_creation_boundary() {
        for name in crate::column::COLUMN_FILES {
            let root = tempdir().unwrap();
            let path = root.path().join(name);
            fs::write(&path, b"evidence").unwrap();
            let buffer = ColumnBuffer::new(1, 50, 1).unwrap();
            assert!(matches!(
                write_raw_columns(root.path(), &buffer),
                Err(StorageError::Io(_))
            ));
            assert_eq!(fs::read(path).unwrap(), b"evidence", "{name}");
            assert!(!root.path().join("segment.meta").exists());
            assert!(!root.path().join("CURRENT").exists());
        }
    }

    #[test]
    fn invalid_target_is_rejected_before_output_is_created() {
        let root = tempdir().unwrap();
        let path = root.path().join("file");
        fs::write(&path, b"original").unwrap();
        let buffer = ColumnBuffer::new(1, 50, 1).unwrap();
        assert!(matches!(
            write_raw_columns(&path, &buffer),
            Err(StorageError::Corrupt(_))
        ));
        assert_eq!(fs::read(path).unwrap(), b"original");
        assert!(matches!(
            write_raw_columns(&root.path().join("missing"), &buffer),
            Err(StorageError::Io(_))
        ));
    }
}
