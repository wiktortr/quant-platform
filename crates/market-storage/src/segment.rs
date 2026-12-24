//! Version-one active, sealing and immutable raw/Zstd generation metadata.
use crate::{Result, StorageError, filesystem};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fs::File, io::Write, num::NonZeroU64, path::Path};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileDescriptor {
    pub data_bytes: u64,
    pub original_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexChecksums {
    pub time: u32,
    pub integrity: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compression: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SegmentMetadata {
    pub format_version: u32,
    pub schema_version: u32,
    pub label_bytes: u64,
    pub generation: u64,
    pub state: String,
    pub committed_rows: u64,
    pub committed_blocks: u64,
    pub created_at_ns: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_exchange_ts: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_exchange_ts: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sealed_at_ns: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_checksums: Option<IndexChecksums>,
    pub sorted: bool,
    pub codec: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compression_level: Option<u64>,
    pub block_rows: u32,
    pub columns: BTreeMap<String, FileDescriptor>,
    pub trade_id_offsets: FileDescriptor,
    pub indexes: BTreeMap<String, FileDescriptor>,
}
impl SegmentMetadata {
    pub fn empty(generation: NonZeroU64, created_at_ns: i64, block_rows: u32) -> Result<Self> {
        if block_rows == 0 {
            return Err(StorageError::Invalid("block_rows must be positive"));
        }
        let zero = FileDescriptor {
            data_bytes: 0,
            original_bytes: 0,
        };
        Ok(Self {
            format_version: 1,
            schema_version: 2,
            label_bytes: 0,
            generation: generation.get(),
            state: "active".into(),
            committed_rows: 0,
            committed_blocks: 0,
            created_at_ns,
            min_exchange_ts: None,
            max_exchange_ts: None,
            sealed_at_ns: None,
            index_checksums: None,
            sorted: false,
            codec: "none".into(),
            compression_level: None,
            block_rows,
            columns: [
                "exchange_ts",
                "receive_ts",
                "price",
                "quantity",
                "side",
                "trade_id",
            ]
            .into_iter()
            .map(|name| (name.into(), zero.clone()))
            .collect(),
            trade_id_offsets: FileDescriptor {
                data_bytes: 8,
                original_bytes: 8,
            },
            indexes: ["time", "integrity"]
                .into_iter()
                .map(|name| (name.into(), zero.clone()))
                .collect(),
        })
    }
    pub fn validate(&self) -> Result<()> {
        if self.generation == 0
            || self.format_version != 1
            || self.schema_version != 2
            || self.committed_rows > u64::MAX / 128
            || self.label_bytes > self.committed_rows * 128
            || !matches!(self.state.as_str(), "active" | "sealing" | "sealed")
            || !matches!(self.codec.as_str(), "none" | "zstd")
            || self.block_rows == 0
        {
            return Err(StorageError::Corrupt("unsupported raw segment descriptor"));
        }
        if (self.state == "sealed"
            && (!self.sorted || self.sealed_at_ns.is_none() || self.index_checksums.is_none()))
            || (self.state != "sealed" && (self.sorted || self.sealed_at_ns.is_some()))
        {
            return Err(StorageError::Corrupt("invalid sealed lifecycle descriptor"));
        }
        let compressed = self.codec == "zstd";
        if compressed
            && (self.committed_blocks > u64::from(u32::MAX)
                || self.state != "sealed"
                || !matches!(self.compression_level, Some(1..=22))
                || self.index_checksums.and_then(|c| c.compression).is_none())
            || !compressed
                && (self.compression_level.is_some()
                    || self
                        .index_checksums
                        .is_some_and(|c| c.compression.is_some()))
        {
            return Err(StorageError::Corrupt("invalid compression lifecycle"));
        }
        let rows = self.committed_rows;
        let expected = Self::empty(
            NonZeroU64::new(self.generation).ok_or(StorageError::Overflow)?,
            self.created_at_ns,
            self.block_rows,
        )?;
        if self.columns.len() != expected.columns.len()
            || self.indexes.len() != if compressed { 3 } else { 2 }
        {
            return Err(StorageError::Corrupt("missing or unknown file descriptors"));
        }
        for name in expected.columns.keys() {
            let descriptor = self
                .columns
                .get(name)
                .ok_or(StorageError::Corrupt("missing column"))?;
            let bytes = match name.as_str() {
                "side" => rows,
                "trade_id" => {
                    if descriptor.original_bytes < rows
                        || (rows == 0 && descriptor.original_bytes != 0)
                    {
                        return Err(StorageError::Corrupt("invalid ID payload size"));
                    }
                    descriptor.original_bytes
                }
                _ => rows.checked_mul(8).ok_or(StorageError::Overflow)?,
            };
            if (!compressed && descriptor.data_bytes != bytes) || descriptor.original_bytes != bytes
            {
                return Err(StorageError::Corrupt("raw column size mismatch"));
            }
        }
        let offsets = rows
            .checked_add(1)
            .and_then(|n| n.checked_mul(8))
            .ok_or(StorageError::Overflow)?;
        if self.trade_id_offsets
            != (FileDescriptor {
                data_bytes: offsets,
                original_bytes: offsets,
            })
        {
            return Err(StorageError::Corrupt("offset descriptor mismatch"));
        }
        let index_bytes = self
            .committed_blocks
            .checked_mul(32)
            .ok_or(StorageError::Overflow)?;
        for name in ["time", "integrity"] {
            if self.indexes.get(name)
                != Some(&FileDescriptor {
                    data_bytes: index_bytes,
                    original_bytes: index_bytes,
                })
            {
                return Err(StorageError::Corrupt("index descriptor mismatch"));
            }
        }
        if compressed {
            let bytes = self
                .committed_blocks
                .checked_mul(6 * 32)
                .ok_or(StorageError::Overflow)?;
            if self.indexes.get("compression")
                != Some(&FileDescriptor {
                    data_bytes: bytes,
                    original_bytes: bytes,
                })
            {
                return Err(StorageError::Corrupt("compression index size mismatch"));
            }
        }
        if rows == 0 {
            if self.committed_blocks != 0
                || self.min_exchange_ts.is_some()
                || self.max_exchange_ts.is_some()
            {
                return Err(StorageError::Corrupt(
                    "nonempty descriptor for empty segment",
                ));
            }
        } else if self.committed_blocks == 0
            || self.committed_blocks > rows
            || self
                .committed_blocks
                .checked_mul(u64::from(self.block_rows))
                .is_none_or(|n| n < rows)
            || !matches!((self.min_exchange_ts, self.max_exchange_ts), (Some(min), Some(max)) if min <= max)
        {
            return Err(StorageError::Corrupt(
                "invalid block coverage or time extrema",
            ));
        }
        Ok(())
    }
    pub(crate) fn file_lengths(&self) -> impl Iterator<Item = (String, u64)> + '_ {
        self.columns
            .iter()
            .map(|(name, d)| {
                (
                    format!(
                        "{name}.col{}",
                        if self.codec == "zstd" { ".zst" } else { "" }
                    ),
                    d.data_bytes,
                )
            })
            .chain(
                crate::execution::FILES
                    .into_iter()
                    .zip([
                        self.committed_rows,
                        self.committed_rows,
                        self.committed_rows * 8,
                        self.committed_rows * 8,
                        self.label_bytes,
                        self.committed_rows * 4,
                    ])
                    .map(|(k, n)| (k.to_owned(), n)),
            )
            .chain(std::iter::once((
                "trade_id.offsets".into(),
                self.trade_id_offsets.data_bytes,
            )))
            .chain(
                self.indexes
                    .iter()
                    .map(|(name, d)| (format!("{name}.idx"), d.data_bytes)),
            )
    }
    pub(crate) fn physical_bytes(&self) -> Result<u64> {
        self.file_lengths().try_fold(0u64, |sum, (_, n)| {
            sum.checked_add(n).ok_or(StorageError::Overflow)
        })
    }
    /// Write once in staging, without modifying an existing metadata file or publishing rows.
    pub fn write_new(&self, directory: &Path) -> Result<()> {
        self.validate()?;
        filesystem::directory(directory)?;
        let text = toml::to_string(self)?;
        if text.len() as u64 > filesystem::MAX_METADATA_BYTES {
            return Err(StorageError::Limit("segment metadata exceeds 64 KiB"));
        }
        File::create_new(directory.join("segment.meta"))?.write_all(text.as_bytes())?;
        Ok(())
    }
    pub fn read(directory: &Path) -> Result<Self> {
        filesystem::directory(directory)?;
        let value: Self = filesystem::read_metadata(&directory.join("segment.meta"))?;
        value.validate()?;
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn metadata() -> SegmentMetadata {
        SegmentMetadata::empty(NonZeroU64::new(1).unwrap(), i64::MIN, 8192).unwrap()
    }

    #[test]
    fn empty_prefix_describes_all_physical_files_without_instrument_identity() {
        let value = metadata();
        value.validate().unwrap();
        assert_eq!(value.committed_rows, 0);
        assert_eq!(value.committed_blocks, 0);
        assert_eq!(value.columns.len(), 6);
        for name in [
            "exchange_ts",
            "receive_ts",
            "price",
            "quantity",
            "side",
            "trade_id",
        ] {
            assert_eq!(
                value.columns[name],
                FileDescriptor {
                    data_bytes: 0,
                    original_bytes: 0
                }
            );
        }
        assert_eq!(
            value.trade_id_offsets,
            FileDescriptor {
                data_bytes: 8,
                original_bytes: 8
            }
        );
        assert_eq!(value.indexes.len(), 2);
        for name in ["time", "integrity"] {
            assert_eq!(value.indexes[name].data_bytes, 0);
        }
        let text = toml::to_string(&value).unwrap();
        for absent in [
            "uuid",
            "instrument",
            "sealed_at",
            "min_exchange_ts",
            "max_exchange_ts",
            "buffered_rows",
        ] {
            assert!(!text.contains(absent), "{absent}");
        }
        assert_eq!(toml::from_str::<SegmentMetadata>(&text).unwrap(), value);
    }

    #[test]
    fn altered_versions_identity_lifecycle_and_visibility_are_rejected() {
        let mutations: [fn(&mut SegmentMetadata); 9] = [
            |m| m.format_version = 2,
            |m| m.schema_version = 3,
            |m| m.generation = 0,
            |m| m.state = "sealed".into(),
            |m| m.codec = "zstd".into(),
            |m| m.sorted = true,
            |m| m.committed_rows = 1,
            |m| m.committed_blocks = 1,
            |m| m.block_rows = 0,
        ];
        for mutate in mutations {
            let mut value = metadata();
            mutate(&mut value);
            assert!(value.validate().is_err(), "{value:?}");
        }
        assert!(matches!(
            SegmentMetadata::empty(NonZeroU64::new(1).unwrap(), 0, 0),
            Err(StorageError::Invalid(_))
        ));
    }

    #[test]
    fn descriptor_coverage_and_original_sizes_are_validated() {
        let mutations: [fn(&mut SegmentMetadata); 6] = [
            |m| {
                m.columns.remove("price");
            },
            |m| {
                m.columns.insert(
                    "uuid".into(),
                    FileDescriptor {
                        data_bytes: 0,
                        original_bytes: 0,
                    },
                );
            },
            |m| m.columns.get_mut("price").unwrap().original_bytes = 8,
            |m| m.trade_id_offsets.data_bytes = 0,
            |m| {
                m.indexes.remove("integrity");
            },
            |m| m.indexes.get_mut("time").unwrap().data_bytes = 32,
        ];
        for mutate in mutations {
            let mut value = metadata();
            mutate(&mut value);
            assert!(value.validate().is_err());
        }
    }

    #[test]
    fn write_new_roundtrips_and_never_replaces_existing_metadata() {
        let root = tempdir().unwrap();
        let value = metadata();
        value.write_new(root.path()).unwrap();
        assert_eq!(SegmentMetadata::read(root.path()).unwrap(), value);
        let path = root.path().join("segment.meta");
        let original = fs_bytes(&path);
        let mut next = value;
        next.created_at_ns = i64::MAX;
        assert!(matches!(
            next.write_new(root.path()),
            Err(StorageError::Io(_))
        ));
        assert_eq!(fs_bytes(&path), original);
    }
    fn fs_bytes(path: &Path) -> Vec<u8> {
        std::fs::read(path).unwrap()
    }

    #[test]
    fn invalid_metadata_is_rejected_before_file_creation() {
        let root = tempdir().unwrap();
        let mut value = metadata();
        value.committed_rows = 1;
        assert!(value.write_new(root.path()).is_err());
        assert!(!root.path().join("segment.meta").exists());
        assert!(matches!(
            SegmentMetadata::read(root.path()),
            Err(StorageError::Io(_))
        ));
    }

    #[test]
    fn persisted_extra_and_missing_fields_are_rejected() {
        let root = tempdir().unwrap();
        let source = toml::to_string(&metadata()).unwrap();
        let path = root.path().join("segment.meta");
        std::fs::write(&path, format!("uuid = 'forbidden'\n{source}")).unwrap();
        assert!(matches!(
            SegmentMetadata::read(root.path()),
            Err(StorageError::Toml(_))
        ));
        std::fs::write(path, source.replace("generation = 1\n", "")).unwrap();
        assert!(matches!(
            SegmentMetadata::read(root.path()),
            Err(StorageError::Toml(_))
        ));
    }
}
