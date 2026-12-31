use crate::{
    Result, StorageError,
    filesystem::{self, atomic_metadata, read_metadata},
    partition::{Partition, PartitionResolver},
};
use market_types::{InstrumentId, InstrumentMetadata, Scale};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions, TryLockError},
    num::NonZeroU64,
    path::{Path, PathBuf},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LayoutMetadata {
    layout_version: u32,
    partition_interval_ns: i64,
    partition_anchor_ns: i64,
    timezone: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct InstrumentFile {
    metadata_version: u32,
    candles: Option<market_types::CandleSettings>,
    uuid: String,
    price_scale: u8,
    quantity_scale: u8,
}
impl From<InstrumentMetadata> for InstrumentFile {
    fn from(value: InstrumentMetadata) -> Self {
        Self {
            metadata_version: 2,
            candles: None,
            uuid: value.uuid.to_string(),
            price_scale: value.price_scale.get(),
            quantity_scale: value.quantity_scale.get(),
        }
    }
}
impl InstrumentFile {
    fn validate(self, expected: InstrumentId) -> Result<InstrumentMetadata> {
        let uuid: InstrumentId = self.uuid.parse()?;
        if self.metadata_version != 2 || uuid != expected {
            return Err(StorageError::Corrupt(
                "instrument metadata version or directory identity mismatch",
            ));
        }
        Ok(InstrumentMetadata {
            uuid,
            price_scale: Scale::new(self.price_scale)?,
            quantity_scale: Scale::new(self.quantity_scale)?,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Registration {
    Created,
    Existing,
}

/// One owning handle per data root. No unbounded in-memory registry cache.
/// Mutations require &mut self; the OS lock remains held until this handle drops.
pub type RegistrySnapshot =
    std::collections::HashMap<InstrumentId, (InstrumentMetadata, market_types::CandleSettings)>;
pub struct Registry {
    snapshot: Option<RegistrySnapshot>,
    _lock: std::sync::Arc<File>,
    layout: PathBuf,
    resolver: PartitionResolver,
}
impl Registry {
    pub fn open(root: impl AsRef<Path>, interval_ns: i64) -> Result<Self> {
        Self::open_snapshot(root, interval_ns, None)
    }
    pub(crate) fn open_snapshot(
        root: impl AsRef<Path>,
        interval_ns: i64,
        snapshot: Option<RegistrySnapshot>,
    ) -> Result<Self> {
        let resolver = PartitionResolver::new(interval_ns)?;
        let root = root.as_ref();
        fs::create_dir_all(root)?;
        filesystem::directory(root)?;
        let lock_path = root.join(".engine.lock");
        match fs::symlink_metadata(&lock_path) {
            Ok(meta) if !meta.file_type().is_file() => {
                return Err(StorageError::Corrupt("lock must be a regular file"));
            }
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => (),
        }
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)?;
        lock.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => StorageError::Locked,
            TryLockError::Error(e) => StorageError::Io(e),
        })?;
        let datasets = root.join("datasets");
        filesystem::ensure_directory(&datasets)?;
        let trades = datasets.join("trades");
        filesystem::ensure_directory(&trades)?;
        // Never reinterpret another layout as v1 or silently open an empty parallel layout.
        for entry in fs::read_dir(&trades)? {
            let entry = entry?;
            if entry.file_name() != "layout_v1" {
                return Err(StorageError::LayoutMismatch);
            }
        }
        let layout = trades.join("layout_v1");
        filesystem::ensure_directory(&layout)?;
        let expected = LayoutMetadata {
            layout_version: 1,
            partition_interval_ns: interval_ns,
            partition_anchor_ns: 0,
            timezone: "UTC".into(),
        };
        let path = layout.join("layout.toml");
        match fs::symlink_metadata(&path) {
            Ok(_) => {
                let actual: LayoutMetadata = read_metadata(&path)?;
                if actual != expected {
                    return Err(StorageError::LayoutMismatch);
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                if fs::read_dir(&layout)?.next().is_some() {
                    return Err(StorageError::Corrupt("nonempty layout lacks layout.toml"));
                }
                atomic_metadata(&path, &expected)?;
            }
            Err(e) => return Err(e.into()),
        }
        let registry = Self {
            snapshot,
            _lock: std::sync::Arc::new(lock),
            layout,
            resolver,
        };
        // Streaming validation restores domain values without loading all instruments into RAM.
        for entry in fs::read_dir(&registry.layout)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name
                .to_str()
                .ok_or(StorageError::Corrupt("non-UTF-8 instrument directory"))?;
            if name == "layout.toml" || name.ends_with(".tmp") {
                continue;
            }
            let id = name.parse::<InstrumentId>()?;
            filesystem::directory(&entry.path())?;
            registry.instrument_metadata(id)?;
        }
        if let Some(entries) = &registry.snapshot {
            // The snapshot is not published until bootstrap completes. Synchronize
            // the common parent once, before the storage engine can accept writes.
            let mut changed = false;
            for id in entries.keys() {
                let path = registry.layout.join(id.to_string());
                match fs::create_dir(&path) {
                    Ok(()) => changed = true,
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                        filesystem::directory(&path)?
                    }
                    Err(e) => return Err(e.into()),
                }
            }
            if changed {
                filesystem::sync_directory(&registry.layout)?;
            }
        }
        Ok(registry)
    }

    pub(crate) fn owner_guard(&self) -> std::sync::Arc<File> {
        std::sync::Arc::clone(&self._lock)
    }
    pub fn layout_path(&self) -> &Path {
        &self.layout
    }
    pub fn partition_resolver(&self) -> PartitionResolver {
        self.resolver
    }

    pub fn instrument_metadata(&self, id: InstrumentId) -> Result<InstrumentMetadata> {
        if let Some(entries) = &self.snapshot {
            return entries
                .get(&id)
                .map(|v| v.0)
                .ok_or(StorageError::UnknownInstrument(id));
        }
        let path = self.layout.join(id.to_string());
        match fs::symlink_metadata(&path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(StorageError::UnknownInstrument(id));
            }
            Err(e) => return Err(e.into()),
            Ok(_) => filesystem::directory(&path)?,
        }
        let file: InstrumentFile = read_metadata(&path.join("metadata.toml"))?;
        file.validate(id)
    }

    pub(crate) fn candles(
        &mut self,
        id: InstrumentId,
        update: Option<market_types::CandleSettings>,
    ) -> Result<market_types::CandleSettings> {
        if let Some(entries) = &mut self.snapshot {
            let item = entries
                .get_mut(&id)
                .ok_or(StorageError::UnknownInstrument(id))?;
            if let Some(cfg) = update {
                item.1 = cfg;
            }
            return Ok(item.1.clone());
        }
        self.instrument_metadata(id)?;
        let p = self.layout.join(id.to_string()).join("metadata.toml");
        let mut file: InstrumentFile = read_metadata(&p)?;
        if let Some(settings) = update {
            file.candles = Some(settings);
            atomic_metadata(&p, &file)?;
        }
        Ok(file.candles.unwrap_or_default())
    }
    pub fn register_instrument(&mut self, metadata: InstrumentMetadata) -> Result<Registration> {
        self.register_configured(metadata, None)
    }
    pub(crate) fn register_configured(
        &mut self,
        metadata: InstrumentMetadata,
        candles: Option<market_types::CandleSettings>,
    ) -> Result<Registration> {
        match self.instrument_metadata(metadata.uuid) {
            Ok(existing) if existing == metadata => return Ok(Registration::Existing),
            Ok(_) => return Err(StorageError::MetadataConflict(metadata.uuid)),
            Err(StorageError::UnknownInstrument(_)) => (),
            Err(error) => return Err(error),
        }
        if let Some(entries) = &mut self.snapshot {
            entries
                .try_reserve(1)
                .map_err(|_| StorageError::Allocation)?;
            filesystem::ensure_directory(&self.layout.join(metadata.uuid.to_string()))?;
            entries.insert(metadata.uuid, (metadata, candles.unwrap_or_default()));
            return Ok(Registration::Created);
        }
        let temporary = self.layout.join(format!("{}.tmp", metadata.uuid));
        fs::create_dir(&temporary)?;
        let mut file = InstrumentFile::from(metadata);
        file.candles = candles;
        atomic_metadata(&temporary.join("metadata.toml"), &file)?;
        fs::rename(&temporary, self.layout.join(metadata.uuid.to_string()))?;
        filesystem::sync_directory(&self.layout)?;
        Ok(Registration::Created)
    }

    /// Create an unpublished staging directory. No CURRENT file or row visibility.
    /// Numeric IDs cannot contain path components; names use at least six digits.
    pub fn create_staging_generation(
        &mut self,
        instrument: InstrumentId,
        partition: &Partition,
        segment: NonZeroU64,
        generation: NonZeroU64,
    ) -> Result<PathBuf> {
        self.instrument_metadata(instrument)?;
        let canonical = self.resolver.parse(partition.name())?;
        if &canonical != partition {
            return Err(StorageError::Invalid("partition belongs to another layout"));
        }
        let instrument_path = self.layout.join(instrument.to_string());
        let partition_path = instrument_path.join(partition.name());
        filesystem::ensure_directory(&partition_path)?;
        let segment_path = partition_path.join(format!("{segment:06}"));
        filesystem::ensure_directory(&segment_path)?;
        let generation_path = segment_path.join(format!("gen_{generation:06}.tmp"));
        fs::create_dir(&generation_path)?;
        Ok(generation_path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn metadata() -> InstrumentMetadata {
        InstrumentMetadata {
            uuid: "019b2a1c-7f10-7000-8000-123456789abc".parse().unwrap(),
            price_scale: Scale::new(0).unwrap(),
            quantity_scale: Scale::new(18).unwrap(),
        }
    }

    #[test]
    fn instrument_file_roundtrips_only_the_specified_fields_and_boundary_scales() {
        let domain = metadata();
        let source = toml::to_string(&InstrumentFile::from(domain)).unwrap();
        let table: toml::Table = toml::from_str(&source).unwrap();
        assert_eq!(table.len(), 4);
        for name in ["metadata_version", "uuid", "price_scale", "quantity_scale"] {
            assert!(table.contains_key(name));
        }
        assert_eq!(
            toml::from_str::<InstrumentFile>(&source)
                .unwrap()
                .validate(domain.uuid)
                .unwrap(),
            domain
        );
        assert!(
            toml::from_str::<InstrumentFile>(&format!("{source}symbol = 'forbidden'\n")).is_err()
        );
    }

    #[test]
    fn persisted_uuid_must_be_v7_canonical_and_match_directory_identity() {
        let domain = metadata();
        for uuid in [
            "invalid",
            "019b2a1c-7f10-4000-8000-123456789abc",
            "019B2A1C-7F10-7000-8000-123456789ABC",
        ] {
            let mut file = InstrumentFile::from(domain);
            file.uuid = uuid.into();
            assert!(matches!(
                file.validate(domain.uuid),
                Err(StorageError::Domain(_))
            ));
        }
        let other = "019b2a1c-7f10-7000-8000-123456789abd".parse().unwrap();
        assert!(matches!(
            InstrumentFile::from(domain).validate(other),
            Err(StorageError::Corrupt(_))
        ));
    }

    #[test]
    fn unsupported_versions_and_each_invalid_scale_are_rejected() {
        let domain = metadata();
        let mut version = InstrumentFile::from(domain);
        version.metadata_version = 3;
        assert!(matches!(
            version.validate(domain.uuid),
            Err(StorageError::Corrupt(_))
        ));
        for price in [true, false] {
            let mut file = InstrumentFile::from(domain);
            if price {
                file.price_scale = 19;
            } else {
                file.quantity_scale = 255;
            }
            assert!(matches!(
                file.validate(domain.uuid),
                Err(StorageError::Domain(_))
            ));
        }
    }

    #[test]
    fn invalid_interval_has_no_filesystem_side_effects() {
        let root = tempdir().unwrap();
        let absent = root.path().join("absent");
        assert!(matches!(
            Registry::open(&absent, 1),
            Err(StorageError::Invalid(_))
        ));
        assert!(!absent.exists());
    }

    #[test]
    fn wrong_lock_type_and_alternative_layout_fail_and_release_ownership() {
        let root = tempdir().unwrap();
        let lock = root.path().join(".engine.lock");
        fs::create_dir(&lock).unwrap();
        assert!(matches!(
            Registry::open(root.path(), 1_000_000_000),
            Err(StorageError::Corrupt(_))
        ));
        fs::remove_dir(lock).unwrap();
        let alternate = root.path().join("datasets/trades/layout_v2");
        fs::create_dir_all(&alternate).unwrap();
        assert!(matches!(
            Registry::open(root.path(), 1_000_000_000),
            Err(StorageError::LayoutMismatch)
        ));
        fs::remove_dir(alternate).unwrap();
        let registry = Registry::open(root.path(), 1_000_000_000).unwrap();
        assert_eq!(registry.partition_resolver().interval_ns(), 1_000_000_000);
    }

    #[test]
    fn malformed_existing_registration_is_not_recreated() {
        let root = tempdir().unwrap();
        let mut registry = Registry::open(root.path(), 1_000_000_000).unwrap();
        let domain = metadata();
        let path = registry.layout_path().join(domain.uuid.to_string());
        fs::create_dir(&path).unwrap();
        assert!(matches!(
            registry.register_instrument(domain),
            Err(StorageError::Io(_))
        ));
        assert!(!path.join("metadata.toml").exists());
        assert!(
            !registry
                .layout_path()
                .join(format!("{}.tmp", domain.uuid))
                .exists()
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn startup_rejects_non_utf8_instrument_names() {
        use std::{ffi::OsString, os::unix::ffi::OsStringExt};
        let root = tempdir().unwrap();
        let registry = Registry::open(root.path(), 1_000_000_000).unwrap();
        let path = registry.layout_path().join(OsString::from_vec(vec![0xff]));
        drop(registry);
        fs::create_dir(&path).unwrap();
        assert!(matches!(
            Registry::open(root.path(), 1_000_000_000),
            Err(StorageError::Corrupt(_))
        ));
        fs::remove_dir(path).unwrap();
        assert!(Registry::open(root.path(), 1_000_000_000).is_ok());
    }
}
