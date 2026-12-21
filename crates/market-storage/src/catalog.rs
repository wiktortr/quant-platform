use crate::{
    Registry, Result, StorageError,
    memory::{MemoryBudget, Reservation},
    partition::Partition,
    recovery,
    segment::SegmentMetadata,
};
use market_types::{InstrumentId, InstrumentMetadata};
use std::{
    fs::{self, File},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
    },
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct SegmentKey {
    pub(crate) partition: i64,
    pub(crate) sequence: u64,
}
pub(crate) struct Generation {
    pub(crate) instrument: InstrumentId,
    pub(crate) partition: Partition,
    pub(crate) key: SegmentKey,
    pub(crate) directory: PathBuf,
    pub(crate) metadata: SegmentMetadata,
    pub(crate) owner: Arc<File>,
    pub(crate) pin: Arc<()>,
    pub(crate) compression_status: AtomicU8,
    pub(crate) corrupted: AtomicBool,
    _memory: Reservation,
}
impl Generation {
    pub(crate) fn new(
        instrument: InstrumentId,
        partition: Partition,
        sequence: u64,
        directory: PathBuf,
        metadata: SegmentMetadata,
        owner: Arc<File>,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        Self::new_reserved(
            instrument,
            partition,
            sequence,
            directory,
            metadata,
            owner,
            budget.reserve(16_384)?,
        )
    }
    pub(crate) fn new_reserved(
        instrument: InstrumentId,
        partition: Partition,
        sequence: u64,
        directory: PathBuf,
        mut metadata: SegmentMetadata,
        owner: Arc<File>,
        memory: Reservation,
    ) -> Result<Arc<Self>> {
        if metadata.index_checksums.is_none() {
            metadata.index_checksums = Some(recovery::index_checksums(&directory, &metadata)?);
        }
        Ok(Arc::new(Self {
            instrument,
            key: SegmentKey {
                partition: partition.start().0,
                sequence,
            },
            partition,
            directory,
            metadata,
            owner,
            pin: Arc::new(()),
            compression_status: AtomicU8::new(0),
            corrupted: AtomicBool::new(false),
            _memory: memory,
        }))
    }
}
struct InstrumentEntry {
    metadata: InstrumentMetadata,
    revision: Arc<AtomicU64>,
    _memory: Reservation,
}
pub(crate) struct Catalog {
    pub(crate) entries: Vec<Arc<Generation>>,
    retired: Vec<Arc<Generation>>,
    instruments: Vec<InstrumentEntry>,
    budget: Arc<MemoryBudget>,
    revision: AtomicU64,
}
impl Catalog {
    pub(crate) fn load(registry: &Registry, budget: Arc<MemoryBudget>) -> Result<Self> {
        let mut catalog = Self {
            entries: Vec::new(),
            retired: Vec::new(),
            instruments: Vec::new(),
            budget,
            revision: AtomicU64::new(1),
        };
        for entry in fs::read_dir(registry.layout_path())? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name
                .to_str()
                .ok_or(StorageError::Corrupt("invalid instrument name"))?;
            if name == "layout.toml" || name.ends_with(".tmp") {
                continue;
            }
            catalog.register(registry.instrument_metadata(name.parse()?)?)?;
        }
        recovery::visit(
            registry,
            &mut |id, partition, sequence, directory, metadata| {
                let generation = Generation::new(
                    id,
                    partition,
                    sequence,
                    directory,
                    metadata,
                    registry.owner_guard(),
                    &catalog.budget,
                )?;
                catalog
                    .entries
                    .try_reserve_exact(1)
                    .map_err(|_| StorageError::Allocation)?;
                catalog.entries.push(generation);
                Ok(())
            },
        )?;
        Ok(catalog)
    }
    pub(crate) fn register(&mut self, metadata: InstrumentMetadata) -> Result<()> {
        if self
            .instruments
            .iter()
            .any(|e| e.metadata.uuid == metadata.uuid)
        {
            return Ok(());
        }
        let memory = self.budget.reserve(1024)?;
        self.instruments
            .try_reserve_exact(1)
            .map_err(|_| StorageError::Allocation)?;
        self.revision
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1))
            .map_err(|_| StorageError::Overflow)?;
        self.instruments.push(InstrumentEntry {
            metadata,
            revision: Arc::new(AtomicU64::new(1)),
            _memory: memory,
        });
        Ok(())
    }
    pub(crate) fn revision(&self, id: InstrumentId) -> Result<u64> {
        let entry = self
            .instruments
            .iter()
            .find(|e| e.metadata.uuid == id)
            .ok_or(StorageError::UnknownInstrument(id))?;
        Ok(entry.revision.load(Ordering::Acquire))
    }
    pub(crate) fn advance(&self, id: InstrumentId) -> Result<()> {
        self.revision
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1))
            .map_err(|_| StorageError::Overflow)?;
        let entry = self
            .instruments
            .iter()
            .find(|e| e.metadata.uuid == id)
            .ok_or(StorageError::UnknownInstrument(id))?;
        entry
            .revision
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1))
            .map_err(|_| StorageError::Overflow)?;
        Ok(())
    }
    pub(crate) fn publish(&mut self, mut generation: Arc<Generation>) -> Result<()> {
        if let Some(index) = self
            .entries
            .iter()
            .position(|g| g.instrument == generation.instrument && g.key == generation.key)
        {
            if self.entries[index].directory != generation.directory {
                self.retired
                    .try_reserve_exact(1)
                    .map_err(|_| StorageError::Allocation)?;
                self.retired.push(Arc::clone(&self.entries[index]));
            }
            if self.entries[index].directory == generation.directory {
                generation.corrupted.store(
                    self.entries[index].corrupted.load(Ordering::Acquire),
                    Ordering::Release,
                );
                Arc::get_mut(&mut generation)
                    .ok_or(StorageError::Invalid(
                        "publication generation already shared",
                    ))?
                    .pin = Arc::clone(&self.entries[index].pin);
            }
            self.entries[index] = generation;
        } else {
            self.entries
                .try_reserve_exact(1)
                .map_err(|_| StorageError::Allocation)?;
            self.entries.push(generation);
        }
        Ok(())
    }
    pub(crate) fn retire_segment(&mut self, index: usize) -> Result<()> {
        self.retired
            .try_reserve_exact(1)
            .map_err(|_| StorageError::Allocation)?;
        let generation = self.entries.swap_remove(index);
        let id = generation.instrument;
        self.retired.push(generation);
        self.advance(id)
    }
    pub(crate) fn cleanup(&mut self) -> Result<()> {
        let mut index = 0;
        while index < self.retired.len() {
            if Arc::strong_count(&self.retired[index]) == 1
                && Arc::strong_count(&self.retired[index].pin) == 1
            {
                let directory = &self.retired[index].directory;
                crate::filesystem::remove_generation(directory)?;
                crate::filesystem::sync_directory(
                    directory
                        .parent()
                        .ok_or(StorageError::Corrupt("retired generation lacks parent"))?,
                )?;
                self.retired.swap_remove(index);
            } else {
                index += 1;
            }
        }
        self.retired.shrink_to_fit();
        Ok(())
    }
    pub(crate) fn metadata(&self, id: InstrumentId) -> Result<InstrumentMetadata> {
        self.instruments
            .iter()
            .find(|e| e.metadata.uuid == id)
            .map(|e| e.metadata)
            .ok_or(StorageError::UnknownInstrument(id))
    }
    pub(crate) fn all_instruments(&self) -> impl Iterator<Item = (InstrumentMetadata, u64)> + '_ {
        self.instruments
            .iter()
            .map(|e| (e.metadata, e.revision.load(Ordering::Acquire)))
    }
    pub(crate) fn global_revision(&self) -> u64 {
        self.revision.load(Ordering::Acquire)
    }
    pub(crate) fn retired_stats(&self, id: InstrumentId, key: SegmentKey) -> Result<(u64, u64)> {
        self.retired
            .iter()
            .filter(|g| g.instrument == id && g.key == key)
            .try_fold((0u64, 0u64), |(count, bytes), g| {
                Ok((
                    count.checked_add(1).ok_or(StorageError::Overflow)?,
                    bytes
                        .checked_add(g.metadata.physical_bytes()?)
                        .ok_or(StorageError::Overflow)?,
                ))
            })
    }
    pub(crate) fn retired_entries(&self) -> impl Iterator<Item = Result<(InstrumentId, u64)>> + '_ {
        self.retired
            .iter()
            .map(|g| Ok((g.instrument, g.metadata.physical_bytes()?)))
    }
    pub(crate) fn retired_count(&self) -> usize {
        self.retired.len()
    }
}

#[derive(Debug, Clone)]
pub struct SegmentInfo {
    pub partition: String,
    pub id: String,
    pub metadata: SegmentMetadata,
    pub buffered_rows: u64,
    pub compression_state: String,
}
pub struct CatalogPage {
    pub instrument_id: InstrumentId,
    pub revision: u64,
    pub items: Vec<SegmentInfo>,
    pub next_offset: Option<usize>,
    pub(crate) _memory: Reservation,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{active::ActiveSegment, buffer::ColumnBuffer, sealing};
    use market_types::Scale;
    #[test]
    fn prefix_revisions_share_a_physical_pin_and_prevent_premature_retirement() {
        let root = tempfile::tempdir().unwrap();
        let mut registry = Registry::open(root.path(), 86_400_000_000_000).unwrap();
        let id = "019b2a1c-7f10-7000-8000-123456789abc".parse().unwrap();
        let metadata = InstrumentMetadata {
            uuid: id,
            price_scale: Scale::new(0).unwrap(),
            quantity_scale: Scale::new(0).unwrap(),
        };
        registry.register_instrument(metadata).unwrap();
        let partition = registry
            .partition_resolver()
            .resolve(market_types::Timestamp(0))
            .unwrap();
        let one = std::num::NonZeroU64::new(1).unwrap();
        let stage = registry
            .create_staging_generation(id, &partition, one, one)
            .unwrap();
        let buffer = ColumnBuffer::new(1, 100, 16).unwrap();
        let mut active = ActiveSegment::publish_initial(
            &stage,
            SegmentMetadata::empty(one, 0, 1).unwrap(),
            &buffer,
        )
        .unwrap();
        let budget = MemoryBudget::new(1_048_576);
        let mut catalog = Catalog::load(&registry, Arc::clone(&budget)).unwrap();
        let old = Arc::clone(&catalog.entries[0]);
        active.stop_assigning().unwrap();
        let prefix = Generation::new(
            id,
            partition.clone(),
            1,
            active.directory.clone(),
            active.metadata.clone(),
            registry.owner_guard(),
            &budget,
        )
        .unwrap();
        catalog.publish(prefix).unwrap();
        assert!(Arc::ptr_eq(&old.pin, &catalog.entries[0].pin));
        let (directory, metadata) = sealing::seal(
            &active.directory,
            &active.metadata,
            16,
            1,
            (&MemoryBudget::new(1_048_576), 128 * 1_048_576),
            1,
        )
        .unwrap();
        let sealed = Generation::new(
            id,
            partition,
            1,
            directory,
            metadata,
            registry.owner_guard(),
            &budget,
        )
        .unwrap();
        catalog.publish(sealed).unwrap();
        catalog.cleanup().unwrap();
        assert_eq!(catalog.retired_count(), 1);
        assert!(old.directory.exists());
        drop(old);
        catalog.cleanup().unwrap();
        assert_eq!(catalog.retired_count(), 0);
        assert!(!active.directory.exists());
    }
    #[test]
    fn catalog_growth_is_admitted_before_allocating_an_instrument_entry() {
        let root = tempfile::tempdir().unwrap();
        let registry = Registry::open(root.path(), 86_400_000_000_000).unwrap();
        let mut catalog = Catalog::load(&registry, MemoryBudget::new(0)).unwrap();
        let metadata = InstrumentMetadata {
            uuid: "019b2a1c-7f10-7000-8000-123456789abc".parse().unwrap(),
            price_scale: Scale::new(0).unwrap(),
            quantity_scale: Scale::new(0).unwrap(),
        };
        assert!(catalog.register(metadata).is_err());
        assert!(catalog.instruments.is_empty());
    }
}
