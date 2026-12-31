//! One bounded owner thread; no HTTP/runtime dependency and no global I/O mutex.
use crate::{
    MaintenanceConfig, Registration, Registry, Result, StorageConfig, StorageError, TradesConfig,
    active::ActiveSegment,
    buffer::ColumnBuffer,
    catalog::{Catalog, CatalogPage, Generation, SegmentInfo},
    compression, filesystem,
    maintenance::{Background, Completed},
    memory::{MemoryBudget, Reservation},
    query::{Query, QueryPage, RamRow, RamSegment, TradeSnapshot},
    recovery,
    resources::Resources,
    retention, sealing,
    segment::SegmentMetadata,
};
use market_types::{InstrumentId, InstrumentMetadata, Trade};
use std::{
    collections::hash_map::RandomState,
    fs,
    mem::size_of,
    num::NonZeroU64,
    sync::{
        Arc,
        mpsc::{self, Receiver, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub mod candles;
const WORKSPACE: usize = 2 * 1_048_576;
const REQUEST_BYTES: usize = 256;

#[derive(Clone, Debug)]
pub struct EngineConfig {
    pub storage: StorageConfig,
    pub trades: TradesConfig,
    pub max_batch_rows: usize,
    pub queue_capacity: usize,
}
impl EngineConfig {
    fn workspace_bytes(&self) -> Result<usize> {
        usize::try_from(self.trades.max_trade_id_bytes)
            .map_err(|_| StorageError::Overflow)?
            .checked_mul(2)
            .and_then(|n| n.checked_add(WORKSPACE))
            .ok_or(StorageError::Overflow)
    }
    fn buffer_bytes(&self) -> Result<usize> {
        usize::try_from(crate::mib_bytes(self.trades.buffer.max_size_mb)?)
            .map_err(|_| StorageError::Overflow)
    }
    fn validate(&self) -> Result<(usize, usize, usize)> {
        let trades = &self.trades;
        let total = usize::try_from(crate::mib_bytes(self.storage.memory_budget_mb)?)
            .map_err(|_| StorageError::Overflow)?;
        let maintenance = usize::try_from(crate::mib_bytes(
            self.storage.maintenance_memory_reserve_mb,
        )?)
        .map_err(|_| StorageError::Overflow)?;
        let foreground = total
            .checked_sub(maintenance)
            .filter(|n| *n > 0)
            .ok_or(StorageError::Invalid("invalid memory reserve"))?;
        let slots =
            usize::try_from(self.storage.max_active_buffers).map_err(|_| StorageError::Overflow)?;
        if !trades.enabled
            || trades.layout_version != 1
            || trades.schema_version != 2
            || trades.format_version != 1
            || trades.partitioning.timezone != "UTC"
            || !trades.segment.sort_on_seal
            || self.storage.max_open_files < 16
            || self.storage.max_mapped_files == 0
            || !matches!(self.storage.read_mode.as_str(), "mmap" | "buffered")
            || maintenance
                < self
                    .workspace_bytes()?
                    .checked_add(sealing::workspace_per_row(
                        usize::try_from(trades.max_trade_id_bytes)
                            .map_err(|_| StorageError::Overflow)?,
                    )?)
                    .and_then(|n| n.checked_add(65_536))
                    .ok_or(StorageError::Overflow)?
            || slots == 0
            || self.queue_capacity == 0
            || self.max_batch_rows == 0
            || self.storage.data_dir.is_empty()
            || self.storage.data_dir.len() > 4096
            || trades.max_trade_id_bytes == 0
            || trades.buffer.max_rows == 0
            || trades.buffer.flush_interval.get() == 0
            || trades.segment.block_rows == 0
            || trades.segment.block_rows > u64::from(u32::MAX)
            || trades.segment.max_rows == 0
            || trades.segment.max_duration.get() == 0
            || self.storage.shutdown_timeout.get() == 0
        {
            return Err(StorageError::Invalid(
                "M3 requires valid v1 trades, positive bounds, 16 file handles and a bounded maintenance workspace",
            ));
        }
        crate::partition::PartitionResolver::new(
            i64::try_from(trades.partitioning.interval.get())
                .map_err(|_| StorageError::Overflow)?,
        )?;
        let minimum = trades
            .max_trade_id_bytes
            .checked_add(49)
            .ok_or(StorageError::Overflow)?;
        if self.buffer_bytes()? < usize::try_from(minimum).map_err(|_| StorageError::Overflow)?
            || crate::mib_bytes(trades.segment.max_size_mb)?
                < minimum.checked_add(64).ok_or(StorageError::Overflow)?
        {
            return Err(StorageError::Invalid(
                "buffer/segment cannot fit one maximum-size record and block indexes",
            ));
        }
        let fixed = slots
            .checked_mul(size_of::<Slot>() + 16_384)
            .and_then(|n| {
                self.queue_capacity
                    .checked_mul(REQUEST_BYTES)
                    .and_then(|q| n.checked_add(q))
            })
            .ok_or(StorageError::Overflow)?;
        let protected = slots.checked_mul(65_536).ok_or(StorageError::Overflow)?;
        let ingress = foreground
            .checked_sub(protected)
            .and_then(|n| n.checked_sub(fixed))
            .and_then(|n| n.checked_sub(self.buffer_bytes().ok()?))
            .and_then(|n| {
                self.queue_capacity
                    .checked_add(2)
                    .and_then(|q| q.checked_mul(REQUEST_BYTES))
                    .and_then(|q| n.checked_sub(q))
            })
            .filter(|n| *n > 0)
            .ok_or(StorageError::Invalid("no memory left for writer progress"))?;
        Ok((foreground, fixed, ingress))
    }
}

#[derive(Debug, Clone)]
pub struct EngineStats {
    pub active_buffers: usize,
    pub buffered_rows: u64,
    pub managed_memory_bytes: usize,
    pub foreground_limit_bytes: usize,
    pub maintenance_reserved_bytes: usize,
    pub failure: Option<String>,
    pub catalog_segments: usize,
    pub retired_generations: usize,
    pub compression_pending: usize,
    pub compression_completed: u64,
    pub maintenance_error: Option<String>,
}
struct Payload {
    rows: Vec<Trade>,
    _global: Reservation,
    _ingress: Reservation,
}
enum Command {
    Ingest(
        InstrumentMetadata,
        u64,
        Payload,
        SyncSender<Result<candles::IngestResult>>,
    ),
    Candles(Box<dyn FnOnce(&mut Writer) + Send>),
    Register(InstrumentMetadata, SyncSender<Result<Registration>>),
    Metadata(InstrumentId, SyncSender<Result<InstrumentMetadata>>),
    Append(InstrumentId, Payload, SyncSender<Result<usize>>),
    Flush(SyncSender<Result<()>>),
    Stats(SyncSender<Result<EngineStats>>),
    Shutdown(SyncSender<Result<()>>),
    Seal(InstrumentId, SyncSender<Result<()>>),
    Capture(InstrumentId, i64, i64, SyncSender<Result<TradeSnapshot>>),
    Inspect(InstrumentId, usize, usize, SyncSender<Result<CatalogPage>>),
    Overview(SyncSender<Result<crate::inspection::InspectionSnapshot>>),
    FlushScope(InstrumentId, SyncSender<Result<()>>),
}
struct Envelope {
    command: Command,
    _permit: Reservation,
}

pub struct StorageEngine {
    sender: Option<SyncSender<Envelope>>,
    worker: Option<JoinHandle<()>>,
    budget: Arc<MemoryBudget>,
    ingress: Arc<MemoryBudget>,
    config: EngineConfig,
}
impl StorageEngine {
    pub fn open(config: EngineConfig) -> Result<Self> {
        Self::open_with_disk_headroom(config, 128)
    }
    /// Use the parsed maintenance.min_free_disk_mb value when composing the engine.
    pub fn open_with_disk_headroom(config: EngineConfig, min_free_disk_mb: u64) -> Result<Self> {
        Self::open_with_maintenance(
            config,
            MaintenanceConfig {
                min_free_disk_mb,
                ..MaintenanceConfig::default()
            },
        )
    }
    pub fn open_with_maintenance(config: EngineConfig, options: MaintenanceConfig) -> Result<Self> {
        Self::open_with_candles(config, options, Default::default(), None)
    }
    pub fn open_with_candles(
        config: EngineConfig,
        options: MaintenanceConfig,
        candles: candles::CandleConfig,
        clock: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
    ) -> Result<Self> {
        Self::open_registry(config, options, candles, clock, None)
    }
    pub fn open_registry(
        config: EngineConfig,
        options: MaintenanceConfig,
        candles: candles::CandleConfig,
        clock: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
        snapshot: Option<crate::RegistrySnapshot>,
    ) -> Result<Self> {
        if candles.max_intervals_per_instrument == 0
            || candles.max_pending_rebuilds == 0
            || candles.close_tick.get() == 0
            || candles.rebuild_workers == 0
            || candles.retention_enabled && candles.retention_duration.is_none_or(|x| x.get() == 0)
        {
            return Err(StorageError::Invalid("invalid candle configuration"));
        }
        crate::partition::PartitionResolver::new(candles.partition_interval.get() as i64)?;
        let min_free_disk_mb = options.min_free_disk_mb;
        if min_free_disk_mb == 0
            || options.max_pending_tasks == 0
            || options.cleanup_interval.get() == 0
        {
            return Err(StorageError::Invalid("disk headroom must be positive"));
        }
        let disk_headroom = crate::mib_bytes(min_free_disk_mb)?;
        if config.trades.compression.codec != "zstd"
            || !(1..=22).contains(&config.trades.compression.level)
            || config.trades.compression.workers == 0
            || config.trades.compression.check_interval.get() == 0
            || config.trades.retention.duration.get() == 0
            || config.trades.retention.check_interval.get() == 0
        {
            return Err(StorageError::Invalid(
                "invalid compression/retention configuration",
            ));
        }
        let workers = if config.trades.compression.enabled {
            usize::try_from(config.trades.compression.workers)
                .map_err(|_| StorageError::Overflow)?
        } else {
            0
        };
        let reserved = workers
            .checked_mul(12)
            .and_then(|n| n.checked_add(16))
            .ok_or(StorageError::Overflow)?;
        if workers > 0
            && usize::try_from(config.storage.max_open_files).map_err(|_| StorageError::Overflow)?
                < reserved.checked_add(8).ok_or(StorageError::Overflow)?
        {
            return Err(StorageError::Invalid(
                "insufficient handles for writer, compression workers and queries",
            ));
        }
        let (limit, fixed, ingress_limit) = config.validate()?;
        if workers > 0 {
            let block = usize::try_from(config.trades.segment.block_rows)
                .map_err(|_| StorageError::Overflow)?
                .checked_mul(
                    usize::try_from(config.trades.max_trade_id_bytes)
                        .map_err(|_| StorageError::Overflow)?
                        .max(8),
                )
                .ok_or(StorageError::Overflow)?;
            let minimum = block
                .checked_mul(4)
                .and_then(|n| n.checked_add(5 * 1_048_576))
                .and_then(|n| n.checked_add(config.workspace_bytes().ok()?))
                .ok_or(StorageError::Overflow)?;
            if usize::try_from(crate::mib_bytes(
                config.storage.maintenance_memory_reserve_mb,
            )?)
            .map_err(|_| StorageError::Overflow)?
                < minimum
            {
                return Err(StorageError::Invalid(
                    "compression workspace cannot preserve sealing progress",
                ));
            }
        }
        let budget = MemoryBudget::with_floor(
            limit,
            usize::try_from(config.storage.max_active_buffers)
                .map_err(|_| StorageError::Overflow)?
                .checked_mul(65_536)
                .ok_or(StorageError::Overflow)?,
        );
        let maintenance = MemoryBudget::new(
            usize::try_from(crate::mib_bytes(
                config.storage.maintenance_memory_reserve_mb,
            )?)
            .map_err(|_| StorageError::Overflow)?,
        );
        let workspace_bytes = config.workspace_bytes()?;
        let workspace = maintenance.reserve(workspace_bytes)?;
        let fixed_permit = budget.reserve(fixed)?;
        let registry = Registry::open_snapshot(
            &config.storage.data_dir,
            i64::try_from(config.trades.partitioning.interval.get())
                .map_err(|_| StorageError::Overflow)?,
            snapshot,
        )?;
        recovery::startup(
            &registry,
            usize::try_from(config.trades.max_trade_id_bytes)
                .map_err(|_| StorageError::Overflow)?,
            &maintenance,
        )?;
        let mut slots = Vec::new();
        let capacity = usize::try_from(config.storage.max_active_buffers)
            .map_err(|_| StorageError::Overflow)?;
        slots
            .try_reserve_exact(capacity)
            .map_err(|_| StorageError::Allocation)?;
        if slots.capacity() > capacity {
            return Err(StorageError::Allocation);
        }
        let catalog = Catalog::load(&registry, Arc::clone(&budget))?;
        let resources = Resources::with_budget(
            usize::try_from(config.storage.max_open_files).map_err(|_| StorageError::Overflow)?,
            usize::try_from(config.storage.max_mapped_files).map_err(|_| StorageError::Overflow)?,
            Arc::clone(&budget),
            config.storage.read_mode == "mmap",
            reserved,
        );
        let background = if workers > 0 {
            Some(Background::new(
                workers,
                usize::try_from(options.max_pending_tasks).map_err(|_| StorageError::Overflow)?,
                Arc::clone(&maintenance),
                &budget,
            )?)
        } else {
            None
        };
        let mut writer = Writer {
            books: Default::default(),
            registry,
            catalog,
            resources,
            authenticator: Arc::new(RandomState::new()),
            maintenance: Arc::clone(&maintenance),
            disk_headroom,
            background,
            options,
            last_compression: None,
            last_retention: None,
            last_cleanup: None,
            disk_info: crate::inspection::DiskInfo::default(),
            compression_completed: 0,
            maintenance_error: None,
            slots,
            budget: Arc::clone(&budget),
            limit,
            config: config.clone(),
            failure: None,
            _fixed: fixed_permit,
            _workspace: workspace,
        };
        writer.books.cfg = candles;
        writer.books.clock = clock;
        writer.resume_sealing(unix_now()?)?;
        writer.restore_books()?;
        writer.disk_info =
            crate::inspection::sample_disk(std::path::Path::new(&writer.config.storage.data_dir))?;
        writer.maintain(Duration::ZERO, writer.books.now()?)?;
        let (sender, receiver) = mpsc::sync_channel(config.queue_capacity);
        let worker = thread::Builder::new()
            .name("mdse-writer".into())
            .spawn(move || worker_loop(writer, receiver))?;
        Ok(Self {
            sender: Some(sender),
            worker: Some(worker),
            budget,
            ingress: MemoryBudget::new(ingress_limit),
            config,
        })
    }
    fn submit<T>(&self, build: impl FnOnce(SyncSender<Result<T>>) -> Command) -> Result<T> {
        let permit = self.budget.reserve(REQUEST_BYTES)?;
        let (reply, result) = mpsc::sync_channel(1);
        let envelope = Envelope {
            command: build(reply),
            _permit: permit,
        };
        self.sender
            .as_ref()
            .ok_or(StorageError::ShuttingDown)?
            .try_send(envelope)
            .map_err(|error| match error {
                TrySendError::Full(_) => StorageError::Limit("writer queue is full"),
                TrySendError::Disconnected(_) => StorageError::Unavailable,
            })?;
        result.recv().map_err(|_| StorageError::Unavailable)?
    }
    pub fn register_instrument(&self, metadata: InstrumentMetadata) -> Result<Registration> {
        self.submit(|reply| Command::Register(metadata, reply))
    }
    pub fn instrument_metadata(&self, id: InstrumentId) -> Result<InstrumentMetadata> {
        self.submit(|reply| Command::Metadata(id, reply))
    }
    /// Accept a completely validated batch. On operating failure, accepted is an input prefix.
    /// A lost/timed-out reply leaves acceptance uncertain, exactly as with a lost network reply.
    pub fn append_trades(&self, id: InstrumentId, rows: &[Trade]) -> Result<usize> {
        let payload = self.payload(rows)?;
        self.submit(|tx| Command::Append(id, payload, tx))
    }
    fn payload(&self, rows: &[Trade]) -> Result<Payload> {
        if rows.len() > self.config.max_batch_rows {
            return Err(StorageError::Limit("batch row limit exceeded"));
        }
        let resolver = crate::partition::PartitionResolver::new(
            i64::try_from(self.config.trades.partitioning.interval.get())
                .map_err(|_| StorageError::Overflow)?,
        )?;
        let mut bytes = rows
            .len()
            .checked_mul(size_of::<Trade>())
            .ok_or(StorageError::Overflow)?;
        for row in rows {
            if row.trade_id().len() as u64 > self.config.trades.max_trade_id_bytes {
                return Err(StorageError::Limit("trade ID too long"));
            }
            resolver.resolve(row.exchange_ts())?;
            bytes = bytes
                .checked_add(row.trade_id().len() + row.execution.trade_type.raw().len())
                .ok_or(StorageError::Overflow)?;
        }
        let global = self.budget.reserve(bytes)?;
        let ingress = self.ingress.reserve(bytes)?;
        let mut owned = Vec::new();
        owned
            .try_reserve_exact(rows.len())
            .map_err(|_| StorageError::Allocation)?;
        if owned.capacity() > rows.len() {
            return Err(StorageError::Allocation);
        }
        for row in rows {
            let mut trade_id = String::new();
            trade_id
                .try_reserve_exact(row.trade_id().len())
                .map_err(|_| StorageError::Allocation)?;
            if trade_id.capacity() > row.trade_id().len() {
                return Err(StorageError::Allocation);
            }
            trade_id.push_str(row.trade_id());
            owned.push(
                Trade::new(
                    row.exchange_ts(),
                    row.receive_ts(),
                    row.price(),
                    row.quantity(),
                    row.side(),
                    trade_id,
                    self.config.trades.max_trade_id_bytes as usize,
                )?
                .with_execution(row.execution.clone()),
            );
        }
        Ok(Payload {
            rows: owned,
            _global: global,
            _ingress: ingress,
        })
    }
    pub fn ingest_trades(
        &self,
        metadata: InstrumentMetadata,
        revision: u64,
        rows: &[Trade],
    ) -> Result<candles::IngestResult> {
        if rows.is_empty() {
            return Err(StorageError::Invalid("empty ingest"));
        }
        let payload = self.payload(rows)?;
        self.submit(|tx| Command::Ingest(metadata, revision, payload, tx))
    }
    pub fn flush(&self) -> Result<()> {
        self.submit(Command::Flush)
    }
    pub fn inspection_snapshot(&self) -> Result<crate::inspection::InspectionSnapshot> {
        self.submit(Command::Overview)
    }
    pub fn flush_instrument(&self, id: InstrumentId) -> Result<()> {
        self.submit(|reply| Command::FlushScope(id, reply))
    }
    /// Charge transport-independent caller work to the same foreground pool.
    pub fn reserve_memory(&self, bytes: usize) -> Result<crate::inspection::MemoryLease> {
        Ok(crate::inspection::MemoryLease {
            _reservation: self.budget.reserve(bytes)?,
        })
    }
    pub fn stats(&self) -> Result<EngineStats> {
        self.submit(Command::Stats)
    }
    pub fn seal(&self, id: InstrumentId) -> Result<()> {
        self.submit(|reply| Command::Seal(id, reply))
    }
    pub fn snapshot_trades(&self, id: InstrumentId, from: i64, to: i64) -> Result<TradeSnapshot> {
        if from >= to {
            return Err(StorageError::Invalid("invalid snapshot range"));
        }
        self.submit(|reply| Command::Capture(id, from, to, reply))
    }
    pub fn scan_trades(&self, id: InstrumentId, query: Query) -> Result<QueryPage> {
        query.validate()?;
        self.snapshot_trades(id, query.from, query.to)?.scan(query)
    }
    pub fn list_segments(
        &self,
        id: InstrumentId,
        offset: usize,
        limit: usize,
    ) -> Result<CatalogPage> {
        self.submit(|reply| Command::Inspect(id, offset, limit, reply))
    }
    pub fn shutdown(mut self) -> Result<()> {
        let permit = self.budget.reserve(REQUEST_BYTES)?;
        let (reply, result) = mpsc::sync_channel(1);
        self.sender
            .as_ref()
            .ok_or(StorageError::ShuttingDown)?
            .try_send(Envelope {
                command: Command::Shutdown(reply),
                _permit: permit,
            })
            .map_err(|error| match error {
                TrySendError::Full(_) => StorageError::Limit("writer queue is full"),
                TrySendError::Disconnected(_) => StorageError::Unavailable,
            })?;
        let response = result.recv_timeout(Duration::from_nanos(
            self.config.storage.shutdown_timeout.get(),
        ));
        self.sender.take();
        match response {
            Ok(result) => {
                if let Some(worker) = self.worker.take() {
                    worker.join().map_err(|_| StorageError::Unavailable)?;
                }
                result
            }
            Err(_) => Err(StorageError::Unavailable),
        }
    }
}
impl Drop for StorageEngine {
    fn drop(&mut self) {
        // Disconnect initiates best-effort drain; explicit shutdown reports I/O failures.
        self.sender.take();
        if self.worker.as_ref().is_some_and(JoinHandle::is_finished)
            && let Some(worker) = self.worker.take()
        {
            let _ = worker.join();
        }
    }
}
struct Slot {
    instrument: InstrumentId,
    partition: String,
    segment: ActiveSegment,
    buffer: ColumnBuffer,
    executions: Vec<Reservation>,
    created: Duration,
    flushed: Duration,
    _memory: Reservation,
}
struct Writer {
    books: candles::Books,
    registry: Registry,
    catalog: Catalog,
    resources: Arc<Resources>,
    authenticator: Arc<RandomState>,
    maintenance: Arc<MemoryBudget>,
    disk_headroom: u64,
    background: Option<Background>,
    options: MaintenanceConfig,
    last_compression: Option<Duration>,
    last_retention: Option<Duration>,
    last_cleanup: Option<Duration>,
    disk_info: crate::inspection::DiskInfo,
    compression_completed: u64,
    maintenance_error: Option<String>,
    slots: Vec<Slot>,
    budget: Arc<MemoryBudget>,
    limit: usize,
    config: EngineConfig,
    failure: Option<String>,
    _fixed: Reservation,
    _workspace: Reservation,
}
impl Writer {
    fn ensure_available(&self) -> Result<()> {
        if self.failure.is_some() {
            Err(StorageError::Unavailable)
        } else {
            Ok(())
        }
    }
    fn fail(&mut self, error: &StorageError) {
        if self.failure.is_none() {
            self.failure = Some(error.to_string());
        }
    }
    fn publish_slot(&mut self, index: usize) -> Result<()> {
        let slot = &self.slots[index];
        let partition = self.registry.partition_resolver().parse(&slot.partition)?;
        let name = slot
            .segment
            .directory
            .parent()
            .and_then(|p| p.file_name())
            .and_then(|s| s.to_str())
            .ok_or(StorageError::Corrupt("active segment lacks sequence"))?;
        let generation = Generation::new_reserved(
            slot.instrument,
            partition,
            recovery::sequence(name)?,
            slot.segment.directory.clone(),
            slot.segment.metadata.clone(),
            self.registry.owner_guard(),
            self.budget.reserve_critical(16_384)?,
        )?;
        self.catalog.publish(generation)
    }
    fn flush_slot(&mut self, index: usize, now: Duration) -> Result<()> {
        let changed = !self.slots[index].buffer.is_empty();
        let slot = &mut self.slots[index];
        slot.segment
            .flush(&mut slot.buffer, self.config.storage.sync_on_flush)?;
        slot.executions = Vec::new();
        slot.flushed = now;
        if changed
            && let Err(error) = self
                .publish_slot(index)
                .and_then(|()| self.catalog.advance(self.slots[index].instrument))
        {
            self.fail(&error);
            return Err(error);
        }
        Ok(())
    }
    fn retire(&mut self, index: usize, now: Duration) -> Result<()> {
        self.flush_slot(index, now)?;
        let memory = self.budget.reserve_critical(16_384)?;
        self.slots[index].segment.stop_assigning()?;
        let slot = &self.slots[index];
        let partition = self.registry.partition_resolver().parse(&slot.partition)?;
        let sequence = recovery::sequence(
            slot.segment
                .directory
                .parent()
                .and_then(|p| p.file_name())
                .and_then(|s| s.to_str())
                .ok_or(StorageError::Corrupt("missing segment identity"))?,
        )?;
        let rows = sealing::run_capacity(
            &self.maintenance,
            self.config.trades.max_trade_id_bytes as usize,
            self.config.trades.buffer.max_rows as usize,
        )?;
        let (directory, metadata) = match sealing::seal(
            &slot.segment.directory,
            &slot.segment.metadata,
            self.config.trades.max_trade_id_bytes as usize,
            rows,
            (&self.maintenance, self.disk_headroom),
            unix_now()?,
        ) {
            Ok(value) => value,
            Err(error) => {
                self.fail(&error);
                return Err(error);
            }
        };
        let id = self.slots[index].instrument;
        let generation = Generation::new_reserved(
            id,
            partition,
            sequence,
            directory,
            metadata,
            self.registry.owner_guard(),
            memory,
        )?;
        self.catalog.publish(generation)?;
        self.catalog.advance(id)?;
        self.slots.swap_remove(index);
        self.catalog.cleanup()?;
        Ok(())
    }
    fn resume_sealing(&mut self, unix: i64) -> Result<()> {
        while let Some(index) = self
            .catalog
            .entries
            .iter()
            .position(|g| g.metadata.state == "sealing")
        {
            let old = Arc::clone(&self.catalog.entries[index]);
            let memory = self.budget.reserve_critical(16_384)?;
            let rows = sealing::run_capacity(
                &self.maintenance,
                self.config.trades.max_trade_id_bytes as usize,
                self.config.trades.buffer.max_rows as usize,
            )?;
            let (directory, metadata) = sealing::seal(
                &old.directory,
                &old.metadata,
                self.config.trades.max_trade_id_bytes as usize,
                rows,
                (&self.maintenance, self.disk_headroom),
                unix,
            )?;
            let generation = Generation::new_reserved(
                old.instrument,
                old.partition.clone(),
                old.key.sequence,
                directory,
                metadata,
                self.registry.owner_guard(),
                memory,
            )?;
            self.catalog.publish(generation)?;
            self.catalog.advance(old.instrument)?;
            drop(old);
            self.catalog.cleanup()?;
        }
        Ok(())
    }
    fn seal_instrument(&mut self, id: InstrumentId, now: Duration) -> Result<()> {
        self.ensure_available()?;
        self.catalog.metadata(id)?;
        while let Some(index) = self.slots.iter().position(|slot| slot.instrument == id) {
            self.retire(index, now)?;
        }
        self.resume_sealing(unix_now()?)
    }
    fn seal_all(&mut self, now: Duration) -> Result<()> {
        self.ensure_available()?;
        while !self.slots.is_empty() {
            self.retire(0, now)?;
        }
        self.resume_sealing(unix_now()?)
    }
    fn slot(
        &mut self,
        id: InstrumentId,
        partition: &crate::partition::Partition,
        now: Duration,
        unix: i64,
    ) -> Result<usize> {
        if let Some(index) = self
            .slots
            .iter()
            .position(|s| s.instrument == id && s.partition == partition.name())
        {
            return Ok(index);
        }
        if self.slots.len() == self.config.storage.max_active_buffers as usize {
            self.retire(0, now)?;
        }
        let bytes = self.config.buffer_bytes()?;
        let memory = loop {
            match self.budget.reserve(bytes) {
                Ok(permit) => break permit,
                Err(_) if !self.slots.is_empty() => self.retire(0, now)?,
                Err(error) => return Err(error),
            }
        };
        let buffer = ColumnBuffer::new(
            usize::try_from(self.config.trades.buffer.max_rows)
                .map_err(|_| StorageError::Overflow)?,
            bytes,
            usize::try_from(self.config.trades.max_trade_id_bytes)
                .map_err(|_| StorageError::Overflow)?,
        )?;
        let partition_path = self
            .registry
            .layout_path()
            .join(id.to_string())
            .join(partition.name());
        let mut maximum = 0u64;
        let mut resume: Option<ActiveSegment> = None;
        match fs::symlink_metadata(&partition_path) {
            Ok(_) => {
                filesystem::directory(&partition_path)?;
                for entry in fs::read_dir(&partition_path)? {
                    let entry = entry?;
                    let name = entry.file_name();
                    let name = name
                        .to_str()
                        .ok_or(StorageError::Corrupt("invalid segment name"))?;
                    let number = recovery::sequence(name.strip_suffix(".tmp").unwrap_or(name))?;
                    maximum = maximum.max(number);
                    if name.ends_with(".tmp") || retention::is_retired(&entry.path())? {
                        continue;
                    }
                    if let Some((directory, metadata)) = recovery::selected(&entry.path())?
                        && metadata.state == "active"
                    {
                        if resume.is_some() {
                            return Err(StorageError::Corrupt(
                                "multiple active segments in one partition",
                            ));
                        }
                        resume = Some(ActiveSegment {
                            directory,
                            metadata,
                            failed: false,
                        });
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(e.into()),
        }
        let segment = match resume {
            Some(segment) => segment,
            None => {
                let number = maximum
                    .checked_add(1)
                    .and_then(NonZeroU64::new)
                    .ok_or(StorageError::Overflow)?;
                let one = NonZeroU64::new(1).ok_or(StorageError::Overflow)?;
                let staging = self
                    .registry
                    .create_staging_generation(id, partition, number, one)?;
                ActiveSegment::publish_initial(
                    &staging,
                    SegmentMetadata::empty(
                        one,
                        unix,
                        u32::try_from(self.config.trades.segment.block_rows)
                            .map_err(|_| StorageError::Overflow)?,
                    )?,
                    &buffer,
                )?
            }
        };
        self.slots.push(Slot {
            instrument: id,
            partition: partition.name().into(),
            segment,
            buffer,
            executions: Vec::new(),
            created: now,
            flushed: now,
            _memory: memory,
        });
        let index = self.slots.len() - 1;
        self.publish_slot(index)?;
        Ok(index)
    }
    fn append(
        &mut self,
        id: InstrumentId,
        rows: &[Trade],
        now: Duration,
        unix: i64,
    ) -> Result<usize> {
        self.ensure_available()?;
        self.registry.instrument_metadata(id)?;
        if self
            .catalog
            .entries
            .iter()
            .any(|g| g.instrument == id && g.corrupted.load(std::sync::atomic::Ordering::Acquire))
        {
            return Err(StorageError::Corrupt(
                "instrument has unavailable generations",
            ));
        }
        if self.config.trades.retention.enabled {
            let cutoff = retention::cutoff(unix, self.config.trades.retention.duration.get())?;
            if rows.iter().any(|row| row.exchange_ts().0 < cutoff) {
                return Err(StorageError::OutsideRetention);
            }
        }
        for (accepted, trade) in rows.iter().enumerate() {
            let result = self.append_one(id, trade, now, unix);
            if let Err(error) = result {
                if accepted > 0 {
                    self.catalog.advance(id)?;
                }
                if self
                    .slots
                    .iter()
                    .any(|slot| slot.segment.failed || slot.segment.metadata.state != "active")
                {
                    self.fail(&error);
                }
                if !matches!(error, StorageError::Limit(_) | StorageError::Invalid(_)) {
                    self.fail(&error);
                }
                return Err(StorageError::PartialWrite {
                    accepted,
                    source: Box::new(error),
                });
            }
        }
        if !rows.is_empty() {
            self.catalog.advance(id)?;
        }
        Ok(rows.len())
    }
    fn append_one(
        &mut self,
        id: InstrumentId,
        trade: &Trade,
        now: Duration,
        unix: i64,
    ) -> Result<()> {
        let partition = self
            .registry
            .partition_resolver()
            .resolve(trade.exchange_ts())?;
        let mut index = self.slot(id, &partition, now, unix)?;
        let slot = &self.slots[index];
        let rows = slot
            .segment
            .metadata
            .committed_rows
            .checked_add(slot.buffer.len() as u64)
            .ok_or(StorageError::Overflow)?;
        let total = slot
            .segment
            .metadata
            .physical_bytes()?
            .checked_add(slot.buffer.logical_bytes()?)
            .and_then(|n| {
                n.checked_add(
                    63 + trade.trade_id().len() as u64
                        + trade.execution.trade_type.raw().len() as u64,
                )
            })
            .and_then(|n| {
                (slot.buffer.len() as u64 + 1)
                    .div_ceil(u64::from(slot.segment.metadata.block_rows))
                    .checked_mul(64)
                    .and_then(|b| n.checked_add(b))
            })
            .ok_or(StorageError::Overflow)?;
        if rows > 0
            && (rows >= self.config.trades.segment.max_rows
                || total > crate::mib_bytes(self.config.trades.segment.max_size_mb)?
                || now.saturating_sub(slot.created).as_nanos()
                    >= u128::from(self.config.trades.segment.max_duration.get()))
        {
            self.retire(index, now)?;
            index = self.slot(id, &partition, now, unix)?;
        }
        if !self.slots[index].buffer.can_accept(trade) {
            self.flush_slot(index, now)?;
        }
        let extra = if trade.execution != Default::default() {
            Some(
                self.budget
                    .reserve(256 + trade.execution.trade_type.raw().len())?,
            )
        } else {
            None
        };
        self.slots[index].buffer.push(trade)?;
        if let Some(lease) = extra {
            self.slots[index].executions.push(lease)
        }
        Ok(())
    }
    fn flush_all(&mut self, now: Duration) -> Result<()> {
        self.ensure_available()?;
        for index in 0..self.slots.len() {
            self.flush_slot(index, now)?;
        }
        self.catalog.cleanup()
    }
    fn tick(&mut self, now: Duration) -> Result<()> {
        self.ensure_available()?;
        if self.last_cleanup.is_none_or(|last| {
            now.saturating_sub(last).as_nanos() >= u128::from(self.options.cleanup_interval.get())
        }) {
            self.catalog.cleanup()?;
            self.last_cleanup = Some(now);
            match crate::inspection::sample_disk(std::path::Path::new(
                &self.config.storage.data_dir,
            )) {
                Ok(disk) => self.disk_info = disk,
                Err(error) => self.maintenance_error = Some(error.to_string()),
            }
        }
        self.clock_tick(now)?;
        self.maintain(now, self.books.now()?)?;
        let mut index = 0;
        while index < self.slots.len() {
            let slot = &self.slots[index];
            if now.saturating_sub(slot.created).as_nanos()
                >= u128::from(self.config.trades.segment.max_duration.get())
            {
                self.retire(index, now)?;
                continue;
            }
            if !slot.buffer.is_empty()
                && (slot.buffer.full()
                    || now.saturating_sub(slot.flushed).as_nanos()
                        >= u128::from(self.config.trades.buffer.flush_interval.get()))
            {
                self.flush_slot(index, now)?;
            }
            index += 1;
        }
        Ok(())
    }
    fn apply_compression(&mut self, completed: Completed) -> Result<()> {
        match completed.result {
            Err(error) => {
                completed
                    .source
                    .compression_status
                    .store(3, std::sync::atomic::Ordering::Release);
                self.maintenance_error = Some(error.to_string());
                Ok(())
            }
            Ok((directory, metadata)) => {
                let selected = self.catalog.entries.iter().any(|g| {
                    g.instrument == completed.source.instrument
                        && g.key == completed.source.key
                        && g.directory == completed.source.directory
                });
                if !selected {
                    filesystem::remove_generation(&directory)?;
                    return Ok(());
                }
                let memory = self.budget.reserve_critical(16_384)?;
                let generation = Generation::new_reserved(
                    completed.source.instrument,
                    completed.source.partition.clone(),
                    completed.source.key.sequence,
                    directory.clone(),
                    metadata,
                    self.registry.owner_guard(),
                    memory,
                )?;
                compression::publish(&directory, &mut |_| Ok(()))?;
                self.catalog.publish(generation)?;
                self.catalog.advance(completed.source.instrument)?;
                self.compression_completed = self
                    .compression_completed
                    .checked_add(1)
                    .ok_or(StorageError::Overflow)?;
                Ok(())
            }
        }
    }
    fn finish_background(&mut self) -> Result<()> {
        if let Some(background) = &mut self.background {
            let completed = background.finish()?;
            for result in completed {
                self.apply_compression(result)?;
            }
        }
        self.catalog.cleanup()
    }
    fn maintain(&mut self, now: Duration, unix: i64) -> Result<()> {
        loop {
            let completed = match &mut self.background {
                Some(background) => background.next()?,
                None => None,
            };
            let Some(completed) = completed else {
                break;
            };
            self.apply_compression(completed)?;
        }
        if self.config.trades.retention.enabled
            && self.last_retention.is_none_or(|last| {
                now.saturating_sub(last).as_nanos()
                    >= u128::from(self.config.trades.retention.check_interval.get())
            })
        {
            self.apply_retention(unix)?;
            self.last_retention = Some(now);
        }
        if self.last_compression.is_none_or(|last| {
            now.saturating_sub(last).as_nanos()
                >= u128::from(self.config.trades.compression.check_interval.get())
        }) {
            self.last_compression = Some(now);
            if let Some(background) = &mut self.background {
                for source in &self.catalog.entries {
                    if crate::maintenance::eligible(
                        &source.metadata,
                        unix,
                        self.config.trades.compression.delay.get(),
                    ) && source
                        .compression_status
                        .load(std::sync::atomic::Ordering::Acquire)
                        != 3
                        && let Err(error) = background.schedule(
                            source,
                            self.config.trades.max_trade_id_bytes as usize,
                            self.config.trades.compression.level,
                            self.disk_headroom,
                        )
                    {
                        source
                            .compression_status
                            .store(3, std::sync::atomic::Ordering::Release);
                        self.maintenance_error = Some(error.to_string());
                    }
                }
            }
        }
        Ok(())
    }
    fn apply_retention(&mut self, unix: i64) -> Result<()> {
        let cutoff = retention::cutoff(unix, self.config.trades.retention.duration.get())?;
        let mut retired = std::collections::HashSet::new();
        let mut index = 0;
        while index < self.catalog.entries.len() {
            let generation = &self.catalog.entries[index];
            let slot = self.slots.iter().position(|s| {
                s.instrument == generation.instrument && s.segment.directory == generation.directory
            });
            let buffered_max =
                slot.and_then(|n| self.slots[n].buffer.exchange_ts.iter().copied().max());
            let max = generation
                .metadata
                .max_exchange_ts
                .into_iter()
                .chain(buffered_max)
                .max();
            if let Some(max) = max.filter(|max| *max < cutoff) {
                let instrument = generation.instrument;
                if self.hold(instrument, max)? {
                    index += 1;
                    continue;
                }
                let generation = &self.catalog.entries[index];
                let segment = generation
                    .directory
                    .parent()
                    .ok_or(StorageError::Overflow)?;
                retention::retire(segment, &mut |_| Ok(()))?;
                self.catalog.retire_segment(index)?;
                retired.insert(instrument);
                if let Some(slot) = slot {
                    self.slots.swap_remove(slot);
                }
            } else {
                index += 1;
            }
        }
        for id in retired {
            self.refresh_ids(id)?
        }
        self.catalog.cleanup()
    }
    fn capture(&self, id: InstrumentId, from: i64, to: i64) -> Result<TradeSnapshot> {
        self.ensure_available()?;
        let revision = self.catalog.revision(id)?;
        let count = self
            .catalog
            .entries
            .iter()
            .filter(|g| {
                g.instrument == id && g.partition.start().0 < to && g.partition.end().0 > from
            })
            .count();
        let slots = self.slots.iter().filter(|s| s.instrument == id).count();
        let mut bytes = count
            .checked_mul(size_of::<Arc<Generation>>())
            .and_then(|n| {
                slots
                    .checked_mul(size_of::<RamSegment>())
                    .and_then(|b| n.checked_add(b))
            })
            .ok_or(StorageError::Overflow)?;
        for slot in self.slots.iter().filter(|s| s.instrument == id) {
            bytes = bytes
                .checked_add(
                    slot.buffer
                        .len()
                        .checked_mul(
                            size_of::<RamRow>()
                                .checked_add(128)
                                .and_then(|n| {
                                    n.checked_add(self.config.trades.max_trade_id_bytes as usize)
                                })
                                .ok_or(StorageError::Overflow)?,
                        )
                        .ok_or(StorageError::Overflow)?,
                )
                .ok_or(StorageError::Overflow)?;
        }
        let memory = self
            .budget
            .reserve(bytes.checked_add(4096).ok_or(StorageError::Overflow)?)?;
        let mut generations = Vec::new();
        generations
            .try_reserve_exact(count)
            .map_err(|_| StorageError::Allocation)?;
        for generation in self.catalog.entries.iter().filter(|g| {
            g.instrument == id && g.partition.start().0 < to && g.partition.end().0 > from
        }) {
            if matches!((generation.metadata.min_exchange_ts,generation.metadata.max_exchange_ts),(Some(min),Some(max)) if min<to && max>=from)
            {
                generations.push(Arc::clone(generation));
            }
        }
        let mut ram = Vec::new();
        ram.try_reserve_exact(slots)
            .map_err(|_| StorageError::Allocation)?;
        for slot in self
            .slots
            .iter()
            .filter(|s| s.instrument == id && !s.buffer.is_empty())
        {
            let generation = self
                .catalog
                .entries
                .iter()
                .find(|g| g.instrument == id && g.directory == slot.segment.directory)
                .ok_or(StorageError::Corrupt("active segment missing from catalog"))?;
            let mut rows = Vec::new();
            rows.try_reserve_exact(slot.buffer.len())
                .map_err(|_| StorageError::Allocation)?;
            for index in 0..slot.buffer.len() {
                let timestamp = slot.buffer.exchange_ts[index];
                if from <= timestamp && timestamp < to {
                    rows.push(RamRow {
                        ordinal: slot
                            .segment
                            .metadata
                            .committed_rows
                            .checked_add(index as u64)
                            .ok_or(StorageError::Overflow)?,
                        trade: slot.buffer.trade(index)?,
                    });
                }
            }
            ram.push(RamSegment {
                key: generation.key,
                rows,
            });
        }
        Ok(TradeSnapshot {
            instrument: id,
            from,
            to,
            revision,
            generations,
            ram,
            budget: Arc::clone(&self.budget),
            resources: Arc::clone(&self.resources),
            authenticator: Arc::clone(&self.authenticator),
            max_id: self.config.trades.max_trade_id_bytes as usize,
            _memory: memory,
            _owner: self.registry.owner_guard(),
        })
    }
    fn inspect(&self, id: InstrumentId, offset: usize, limit: usize) -> Result<CatalogPage> {
        self.ensure_available()?;
        let revision = self.catalog.revision(id)?;
        if limit == 0 {
            return Err(StorageError::Invalid("inspection limit must be positive"));
        }
        let count = self
            .catalog
            .entries
            .iter()
            .filter(|g| g.instrument == id)
            .count();
        let output = limit.min(count.saturating_sub(offset));
        let memory = self.budget.reserve(
            count
                .checked_mul(size_of::<&Arc<Generation>>())
                .and_then(|n| output.checked_mul(16_384).and_then(|b| n.checked_add(b)))
                .and_then(|n| n.checked_add(1024))
                .ok_or(StorageError::Overflow)?,
        )?;
        let mut ordered = Vec::new();
        ordered
            .try_reserve_exact(count)
            .map_err(|_| StorageError::Allocation)?;
        ordered.extend(self.catalog.entries.iter().filter(|g| g.instrument == id));
        ordered.sort_unstable_by_key(|g| g.key);
        let mut items = Vec::new();
        items
            .try_reserve_exact(output)
            .map_err(|_| StorageError::Allocation)?;
        for generation in ordered.iter().skip(offset).take(output) {
            let buffered_rows = self
                .slots
                .iter()
                .find(|s| s.instrument == id && s.segment.directory == generation.directory)
                .map_or(0, |s| s.buffer.len() as u64);
            items.push(SegmentInfo {
                partition: generation.partition.name().into(),
                id: format!("{:06}", generation.key.sequence),
                metadata: generation.metadata.clone(),
                buffered_rows,
                compression_state: if generation.metadata.codec == "zstd" {
                    "compressed"
                } else {
                    match generation
                        .compression_status
                        .load(std::sync::atomic::Ordering::Acquire)
                    {
                        1 => "queued",
                        2 => "compressing",
                        3 => "failed",
                        _ => "uncompressed",
                    }
                }
                .into(),
            });
        }
        let next = offset
            .checked_add(items.len())
            .ok_or(StorageError::Overflow)?;
        Ok(CatalogPage {
            instrument_id: id,
            revision,
            items,
            next_offset: (next < count).then_some(next),
            _memory: memory,
        })
    }
    fn overview(&self) -> Result<crate::inspection::InspectionSnapshot> {
        self.ensure_available()?;
        let count = self.catalog.all_instruments().count();
        let memory = self.budget.reserve(
            self.catalog
                .entries
                .len()
                .checked_mul(24_576)
                .and_then(|n| count.checked_mul(1024).and_then(|i| n.checked_add(i)))
                .and_then(|n| {
                    self.catalog
                        .retired_count()
                        .checked_mul(64)
                        .and_then(|r| n.checked_add(r))
                })
                .and_then(|n| n.checked_add(4096))
                .ok_or(StorageError::Overflow)?,
        )?;
        let mut instruments = Vec::new();
        instruments
            .try_reserve_exact(count)
            .map_err(|_| StorageError::Allocation)?;
        instruments.extend(self.catalog.all_instruments());
        let mut segments = Vec::new();
        segments
            .try_reserve_exact(self.catalog.entries.len())
            .map_err(|_| StorageError::Allocation)?;
        for g in &self.catalog.entries {
            let slot = self
                .slots
                .iter()
                .find(|s| s.instrument == g.instrument && s.segment.directory == g.directory);
            let buffered_rows = slot.map_or(0, |s| s.buffer.len() as u64);
            let buffered_bytes = slot.map_or(Ok(0), |s| s.buffer.logical_bytes())?;
            let min = g
                .metadata
                .min_exchange_ts
                .into_iter()
                .chain(slot.and_then(|s| s.buffer.exchange_ts.iter().copied().min()))
                .min();
            let max = g
                .metadata
                .max_exchange_ts
                .into_iter()
                .chain(slot.and_then(|s| s.buffer.exchange_ts.iter().copied().max()))
                .max();
            let (retired_count, retired_bytes) = self.catalog.retired_stats(g.instrument, g.key)?;
            segments.push(crate::inspection::InspectionSegment {
                instrument: g.instrument,
                partition: g.partition.clone(),
                sequence: g.key.sequence,
                metadata: g.metadata.clone(),
                buffered_rows,
                buffered_bytes,
                min,
                max,
                corrupted: g.corrupted.load(std::sync::atomic::Ordering::Acquire),
                retired_count,
                retired_bytes,
                compression_state: if g.metadata.codec == "zstd" {
                    "compressed"
                } else {
                    match g
                        .compression_status
                        .load(std::sync::atomic::Ordering::Acquire)
                    {
                        1 => "queued",
                        2 => "compressing",
                        3 => "failed",
                        _ => "uncompressed",
                    }
                }
                .into(),
            });
        }
        instruments.sort_unstable_by_key(|(m, _)| m.uuid.to_string());
        segments.sort_unstable_by_key(|g| {
            (g.instrument.to_string(), g.partition.start().0, g.sequence)
        });
        let mut retired = Vec::new();
        retired
            .try_reserve_exact(self.catalog.retired_count())
            .map_err(|_| StorageError::Allocation)?;
        for entry in self.catalog.retired_entries() {
            retired.push(entry?);
        }
        Ok(crate::inspection::InspectionSnapshot {
            revision: self.catalog.global_revision(),
            instruments,
            segments,
            stats: self.stats(),
            retired,
            disk: self.disk_info.clone(),
            _memory: memory,
        })
    }
    fn stats(&self) -> EngineStats {
        EngineStats {
            active_buffers: self.slots.len(),
            buffered_rows: self.slots.iter().map(|s| s.buffer.len() as u64).sum(),
            managed_memory_bytes: self.budget.used() + self.maintenance.used(),
            foreground_limit_bytes: self.limit,
            maintenance_reserved_bytes: self.maintenance.used(),
            failure: self.failure.clone(),
            catalog_segments: self.catalog.entries.len(),
            retired_generations: self.catalog.retired_count(),
            compression_pending: self.background.as_ref().map_or(0, |b| b.pending.len()),
            compression_completed: self.compression_completed,
            maintenance_error: self.maintenance_error.clone(),
        }
    }
}
fn unix_now() -> Result<i64> {
    let nanos = match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => i128::try_from(d.as_nanos()).map_err(|_| StorageError::Overflow)?,
        Err(e) => -i128::try_from(e.duration().as_nanos()).map_err(|_| StorageError::Overflow)?,
    };
    i64::try_from(nanos).map_err(|_| StorageError::Overflow)
}
fn worker_loop(mut writer: Writer, receiver: Receiver<Envelope>) {
    let origin = Instant::now();
    let period = Duration::from_nanos(
        writer
            .config
            .trades
            .buffer
            .flush_interval
            .get()
            .min(writer.config.trades.segment.max_duration.get())
            .min(writer.config.trades.compression.check_interval.get())
            .min(writer.config.trades.retention.check_interval.get())
            .min(writer.options.cleanup_interval.get())
            .min(50_000_000),
    );
    loop {
        let envelope = match receiver.recv_timeout(period) {
            Ok(message) => Some(message),
            Err(mpsc::RecvTimeoutError::Timeout) => None,
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                let _ = writer.flush_all(origin.elapsed());
                let _ = writer.finish_background();
                break;
            }
        };
        if let Some(envelope) = envelope {
            match envelope.command {
                Command::Candles(f) => f(&mut writer),
                Command::Register(metadata, reply) => {
                    let result = writer
                        .ensure_available()
                        .and_then(|()| writer.registry.register_instrument(metadata))
                        .and_then(|registration| {
                            if let Err(error) = writer.catalog.register(metadata) {
                                writer.fail(&error);
                                return Err(error);
                            }
                            Ok(registration)
                        });
                    let _ = reply.send(result);
                }
                Command::Metadata(id, reply) => {
                    let _ = reply.send(writer.catalog.metadata(id));
                }
                Command::Ingest(m, rev, payload, reply) => {
                    let _ = reply.send(writer.ingest(m, rev, &payload.rows, origin.elapsed()));
                }
                Command::Append(id, payload, reply) => {
                    writer.books.provider.remove(&id);
                    let result = writer.books.now().and_then(|unix| {
                        writer.append_events(id, &payload.rows, origin.elapsed(), unix)
                    });
                    let _ = reply.send(result);
                }
                Command::Flush(reply) => {
                    let result = writer
                        .flush_all(origin.elapsed())
                        .and_then(|_| writer.persist_books(origin.elapsed()));
                    if let Err(ref error) = result {
                        writer.fail(error);
                    }
                    let _ = reply.send(result);
                }
                Command::Overview(reply) => {
                    let _ = reply.send(writer.overview());
                }
                Command::FlushScope(id, reply) => {
                    let result = writer
                        .ensure_available()
                        .and_then(|()| writer.catalog.metadata(id).map(|_| ()))
                        .and_then(|()| {
                            for index in 0..writer.slots.len() {
                                if writer.slots[index].instrument == id {
                                    writer.flush_slot(index, origin.elapsed())?;
                                }
                            }
                            writer.persist_books(origin.elapsed())?;
                            writer.catalog.cleanup()
                        });
                    if let Err(ref error) = result
                        && !matches!(error, StorageError::UnknownInstrument(_))
                    {
                        writer.fail(error);
                    }
                    let _ = reply.send(result);
                }
                Command::Stats(reply) => {
                    let _ = reply.send(Ok(writer.stats()));
                }
                Command::Seal(id, reply) => {
                    let result = writer.seal_instrument(id, origin.elapsed());
                    // A missing caller-supplied identity does not indicate damaged
                    // storage. Preserve availability as for scoped flush requests.
                    if let Err(ref error) = result
                        && !matches!(error, StorageError::UnknownInstrument(_))
                    {
                        writer.fail(error);
                    }
                    let _ = reply.send(result);
                }
                Command::Capture(id, from, to, reply) => {
                    let _ = reply.send(writer.capture(id, from, to));
                }
                Command::Inspect(id, offset, limit, reply) => {
                    let _ = reply.send(writer.inspect(id, offset, limit));
                }
                Command::Shutdown(reply) => {
                    let result = writer
                        .persist_books(origin.elapsed())
                        .and_then(|_| writer.seal_all(origin.elapsed()))
                        .and_then(|()| writer.finish_background());
                    let _ = reply.send(result);
                    break;
                }
            }
        }
        if writer.failure.is_none()
            && let Err(error) = writer.tick(origin.elapsed())
        {
            writer.fail(&error);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use market_types::{FixedPoint, Scale, Timestamp, TradeSide};
    #[derive(serde::Deserialize)]
    struct Defaults {
        storage: StorageConfig,
        datasets: Datasets,
    }
    #[derive(serde::Deserialize)]
    struct Datasets {
        trades: TradesConfig,
    }
    pub(crate) fn config(root: &std::path::Path) -> EngineConfig {
        let defaults: Defaults =
            toml::from_str(include_str!("../../../configs/default.toml")).unwrap();
        let mut config = EngineConfig {
            storage: defaults.storage,
            trades: defaults.datasets.trades,
            max_batch_rows: 1000,
            queue_capacity: 2,
        };
        config.trades.retention.enabled = false;
        config.trades.compression.enabled = false;
        config.storage.data_dir = root.to_str().unwrap().into();
        config.storage.memory_budget_mb = 12;
        config.storage.maintenance_memory_reserve_mb = 4;
        config.storage.max_active_buffers = 2;
        config.trades.buffer.max_size_mb = 1;
        config.trades.buffer.max_rows = 3;
        config.trades.segment.max_rows = 10;
        config.trades.segment.block_rows = 2;
        config.trades.buffer.flush_interval = "1h".to_owned().try_into().unwrap();
        config
    }
    fn instrument() -> InstrumentMetadata {
        InstrumentMetadata {
            uuid: "019b2a1c-7f10-7000-8000-123456789abc".parse().unwrap(),
            price_scale: Scale::new(8).unwrap(),
            quantity_scale: Scale::new(6).unwrap(),
        }
    }
    fn row(ts: i64) -> Trade {
        Trade::new(
            Timestamp(ts),
            Timestamp(-1),
            FixedPoint(-12),
            FixedPoint(1),
            TradeSide::Sell,
            "source-ą".into(),
            256,
        )
        .unwrap()
    }
    fn writer(config: EngineConfig) -> Writer {
        let (limit, fixed, _) = config.validate().unwrap();
        let budget = MemoryBudget::new(limit);
        let maintenance = MemoryBudget::new(4 * 1_048_576);
        let workspace_bytes = config.workspace_bytes().unwrap();
        let registry = Registry::open(&config.storage.data_dir, 86_400_000_000_000).unwrap();
        let mut catalog = Catalog::load(&registry, Arc::clone(&budget)).unwrap();
        catalog.register(instrument()).unwrap();
        let resources = Resources::new(256, 128, limit, true);
        let mut slots = Vec::new();
        slots.reserve_exact(config.storage.max_active_buffers as usize);
        Writer {
            books: Default::default(),
            registry,
            catalog,
            resources,
            authenticator: Arc::new(RandomState::new()),
            maintenance: Arc::clone(&maintenance),
            disk_headroom: 128 * 1_048_576,
            background: None,
            options: MaintenanceConfig::default(),
            last_compression: None,
            last_retention: None,
            last_cleanup: None,
            disk_info: crate::inspection::DiskInfo::default(),
            compression_completed: 0,
            maintenance_error: None,
            slots,
            limit,
            _fixed: budget.reserve(fixed).unwrap(),
            _workspace: maintenance.reserve(workspace_bytes).unwrap(),
            budget,
            config,
            failure: None,
        }
    }
    #[test]
    fn actor_accepts_flushes_restores_and_releases_directory_ownership() {
        let root = tempfile::tempdir().unwrap();
        let config = config(root.path());
        let engine = StorageEngine::open(config.clone()).unwrap();
        let metadata = instrument();
        assert_eq!(
            engine.register_instrument(metadata).unwrap(),
            Registration::Created
        );
        assert!(StorageEngine::open(config.clone()).is_err());
        assert_eq!(
            engine
                .append_trades(metadata.uuid, &[row(-1), row(0), row(1)])
                .unwrap(),
            3
        );
        engine.flush().unwrap();
        let stats = engine.stats().unwrap();
        assert_eq!(stats.buffered_rows, 0);
        assert!(stats.managed_memory_bytes <= 12 * 1_048_576);
        engine.shutdown().unwrap();
        let reopened = StorageEngine::open(config).unwrap();
        assert_eq!(
            reopened.instrument_metadata(metadata.uuid).unwrap(),
            metadata
        );
        assert_eq!(reopened.append_trades(metadata.uuid, &[row(2)]).unwrap(), 1);
        reopened.shutdown().unwrap();
        let path = root.path().join(format!(
            "datasets/trades/layout_v1/{}/1970-01-01T00-00-00Z/000001",
            metadata.uuid
        ));
        let (_, metadata) = recovery::selected(&path).unwrap().unwrap();
        assert_eq!(metadata.committed_rows, 2);
        let (_, next) = recovery::selected(&path.parent().unwrap().join("000002"))
            .unwrap()
            .unwrap();
        assert_eq!(next.committed_rows, 1);
    }
    #[test]
    fn whole_batch_validation_precedes_acceptance() {
        let root = tempfile::tempdir().unwrap();
        let mut config = config(root.path());
        config.max_batch_rows = 2;
        let engine = StorageEngine::open(config).unwrap();
        let metadata = instrument();
        engine.register_instrument(metadata).unwrap();
        assert!(
            engine
                .append_trades(metadata.uuid, &[row(0), row(i64::MAX)])
                .is_err()
        );
        assert!(
            engine
                .append_trades(metadata.uuid, &[row(0), row(1), row(2)])
                .is_err()
        );
        let long = Trade::new(
            Timestamp(0),
            Timestamp(0),
            FixedPoint(1),
            FixedPoint(1),
            TradeSide::Buy,
            "x".repeat(257),
            257,
        )
        .unwrap();
        assert!(
            engine
                .append_trades(metadata.uuid, &[row(0), long])
                .is_err()
        );
        assert_eq!(engine.stats().unwrap().buffered_rows, 0);
        engine.shutdown().unwrap();
    }

    #[test]
    fn sealing_unknown_instrument_does_not_disable_registered_writes_or_shutdown() {
        let root = tempfile::tempdir().unwrap();
        let config = config(root.path());
        let engine = StorageEngine::open(config.clone()).unwrap();
        let metadata = instrument();
        engine.register_instrument(metadata).unwrap();
        engine.append_trades(metadata.uuid, &[row(1)]).unwrap();
        let unknown = "019b2a1c-7f10-7000-8000-000000000001".parse().unwrap();
        assert!(
            matches!(engine.seal(unknown), Err(StorageError::UnknownInstrument(id)) if id == unknown)
        );
        assert!(engine.stats().unwrap().failure.is_none());
        engine.append_trades(metadata.uuid, &[row(2)]).unwrap();
        engine.seal(metadata.uuid).unwrap();
        engine.shutdown().unwrap();
        let reopened = StorageEngine::open(config).unwrap();
        let page = reopened
            .scan_trades(
                metadata.uuid,
                Query {
                    from: 0,
                    to: 3,
                    columns: crate::query::Projection::ALL,
                    limit: 10,
                    max_bytes: 4096,
                    cursor: None,
                },
            )
            .unwrap();
        assert_eq!(
            page.rows
                .iter()
                .map(|r| r.exchange_ts.unwrap())
                .collect::<Vec<_>>(),
            [1, 2]
        );
        drop(page);
        reopened.shutdown().unwrap();
    }

    #[test]
    fn sealing_failure_of_registered_instrument_still_disables_writes() {
        let root = tempfile::tempdir().unwrap();
        let engine = StorageEngine::open(config(root.path())).unwrap();
        let metadata = instrument();
        engine.register_instrument(metadata).unwrap();
        engine.append_trades(metadata.uuid, &[row(1)]).unwrap();
        let column = root.path().join(format!(
            "datasets/trades/layout_v1/{}/1970-01-01T00-00-00Z/000001/gen_000001/price.col",
            metadata.uuid
        ));
        fs::remove_file(column).unwrap();
        assert!(engine.seal(metadata.uuid).is_err());
        assert!(engine.stats().unwrap().failure.is_some());
        assert!(matches!(
            engine.append_trades(metadata.uuid, &[row(2)]),
            Err(StorageError::Unavailable)
        ));
        assert!(engine.shutdown().is_err());
    }
    #[test]
    fn deterministic_scheduler_rotates_by_rows_age_and_buffer_pressure() {
        let root = tempfile::tempdir().unwrap();
        let mut config = config(root.path());
        config.trades.segment.max_rows = 2;
        let mut writer = writer(config);
        let metadata = instrument();
        writer.registry.register_instrument(metadata).unwrap();
        writer
            .append(metadata.uuid, &[row(0), row(1), row(2)], Duration::ZERO, 0)
            .unwrap();
        assert_eq!(writer.slots.len(), 1);
        assert!(
            writer.slots[0]
                .segment
                .directory
                .parent()
                .unwrap()
                .ends_with("000002")
        );
        let first = writer.slots[0]
            .segment
            .directory
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("000001");
        let (_, old) = recovery::selected(&first).unwrap().unwrap();
        assert_eq!(old.state, "sealed");
        assert_eq!(old.committed_rows, 2);
        writer.tick(Duration::from_secs(3600)).unwrap();
        assert!(writer.slots.is_empty());
    }
    #[test]
    fn active_buffer_cap_evicts_safely_and_never_reuses_segment_ids() {
        let root = tempfile::tempdir().unwrap();
        let mut config = config(root.path());
        config.storage.max_active_buffers = 1;
        let mut writer = writer(config);
        let id = instrument().uuid;
        writer.registry.register_instrument(instrument()).unwrap();
        for timestamp in [0, 86_400_000_000_000, 0] {
            writer
                .append(id, &[row(timestamp)], Duration::ZERO, 0)
                .unwrap();
            assert_eq!(writer.slots.len(), 1);
        }
        assert!(
            writer.slots[0]
                .segment
                .directory
                .parent()
                .unwrap()
                .ends_with("000002")
        );
        writer.flush_all(Duration::ZERO).unwrap();
    }
    #[test]
    fn queue_backpressure_releases_command_reservation() {
        let root = tempfile::tempdir().unwrap();
        let config = config(root.path());
        let budget = MemoryBudget::new(4096);
        let (sender, _receiver) = mpsc::sync_channel(1);
        let engine = StorageEngine {
            sender: Some(sender),
            worker: None,
            budget: Arc::clone(&budget),
            ingress: MemoryBudget::new(4096),
            config,
        };
        let (reply, _) = mpsc::sync_channel(1);
        engine
            .sender
            .as_ref()
            .unwrap()
            .try_send(Envelope {
                command: Command::Stats(reply),
                _permit: budget.reserve(256).unwrap(),
            })
            .ok()
            .unwrap();
        assert!(matches!(engine.stats(), Err(StorageError::Limit(_))));
        assert_eq!(budget.used(), 256);
    }
    #[test]
    fn memory_pressure_is_rejected_before_clone_and_invalid_configs_do_not_open_roots() {
        let root = tempfile::tempdir().unwrap();
        let mut config = config(root.path());
        config.storage.maintenance_memory_reserve_mb = 12;
        assert!(StorageEngine::open(config.clone()).is_err());
        config.storage.maintenance_memory_reserve_mb = 1;
        assert!(StorageEngine::open(config.clone()).is_err());
        config.storage.maintenance_memory_reserve_mb = 4;
        config.storage.max_open_files = 15;
        assert!(StorageEngine::open(config.clone()).is_err());
        assert!(!root.path().join(".engine.lock").exists());
        config.storage.max_open_files = 16;
        let budget = MemoryBudget::new(256);
        let (sender, _) = mpsc::sync_channel(1);
        let engine = StorageEngine {
            sender: Some(sender),
            worker: None,
            budget: Arc::clone(&budget),
            ingress: MemoryBudget::new(1),
            config,
        };
        assert!(engine.append_trades(instrument().uuid, &[row(0)]).is_err());
        assert_eq!(budget.used(), 0);
    }
    #[test]
    fn periodic_flush_runs_without_an_explicit_tick_and_shutdown_drains() {
        let root = tempfile::tempdir().unwrap();
        let mut config = config(root.path());
        config.trades.buffer.flush_interval = "2ms".to_owned().try_into().unwrap();
        let engine = StorageEngine::open(config).unwrap();
        let id = instrument().uuid;
        engine.register_instrument(instrument()).unwrap();
        engine.append_trades(id, &[row(0)]).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while engine.stats().unwrap().buffered_rows != 0 {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(2));
        }
        engine.append_trades(id, &[row(1)]).unwrap();
        engine.shutdown().unwrap();
    }
    #[test]
    fn provider_partial_prefix_survives_partition_failure_and_suffix_retry() {
        let root = tempfile::tempdir().unwrap();
        let mut cfg = config(root.path());
        // Retiring the first slot publishes its prefix before the second partition opens.
        cfg.storage.max_active_buffers = 1;
        let e = StorageEngine::open(cfg.clone()).unwrap();
        let m = instrument();
        e.register_instrument(m).unwrap();
        let first = row(0);
        let second = Trade::new(
            Timestamp(86_400_000_000_000),
            Timestamp(1),
            FixedPoint(12),
            FixedPoint(1),
            TradeSide::Buy,
            "next".into(),
            256,
        )
        .unwrap();
        let batch = [first.clone(), first, second];
        let blocked = root.path().join(format!(
            "datasets/trades/layout_v1/{}/1970-01-02T00-00-00Z",
            m.uuid
        ));
        fs::create_dir_all(blocked.parent().unwrap()).unwrap();
        fs::write(&blocked, b"not a directory").unwrap();
        let r = e.ingest_trades(m, 0, &batch).unwrap();
        assert!(r.error.is_some());
        assert_eq!(
            (r.processed, r.inserted, r.processed - r.inserted),
            (2, 1, 1)
        );
        assert!(e.stats().unwrap().failure.is_some());
        drop(e);
        fs::rename(blocked, root.path().join("obstruction")).unwrap();
        let e = StorageEngine::open(cfg).unwrap();
        assert_eq!(
            e.ingest_trades(m, 0, &batch[r.processed..])
                .unwrap()
                .inserted,
            1
        );
        assert_eq!(e.ingest_trades(m, 0, &batch).unwrap().inserted, 0);
        e.shutdown().unwrap();
    }
    #[test]
    fn provider_reports_io_error_during_prefix_publication() {
        let root = tempfile::tempdir().unwrap();
        let mut cfg = config(root.path());
        cfg.trades.buffer.max_rows = 1;
        let mut w = writer(cfg);
        let m = instrument();
        w.registry.register_instrument(m).unwrap();
        let execution = |k| {
            Trade::new(
                Timestamp(k),
                Timestamp(k),
                FixedPoint(100),
                FixedPoint(1),
                TradeSide::Buy,
                format!("io-{k}"),
                256,
            )
            .unwrap()
        };
        w.append(m.uuid, &[execution(0)], Duration::ZERO, 0)
            .unwrap();
        w.flush_all(Duration::ZERO).unwrap();
        let directory = w.slots[0].segment.directory.clone();
        // Force create_new to fail inside an actual flush, not during validation.
        fs::write(directory.join("segment.meta.tmp"), b"occupied").unwrap();
        let r = w
            .ingest(
                m,
                0,
                &[execution(1), execution(1), execution(2)],
                Duration::ZERO,
            )
            .unwrap();
        assert_eq!((r.processed, r.inserted), (2, 1));
        assert!(
            matches!(r.error,Some(StorageError::Io(ref e)) if e.kind()==std::io::ErrorKind::AlreadyExists),
            "{:?}",
            r.error
        );
        assert!(w.failure.is_some());
        assert_eq!(SegmentMetadata::read(&directory).unwrap().committed_rows, 1);
        assert_eq!(w.stats().buffered_rows, 1);
    }
    #[test]
    fn operating_failure_reports_the_accepted_input_prefix_and_disables_writes() {
        let root = tempfile::tempdir().unwrap();
        let mut config = config(root.path());
        config.trades.buffer.max_rows = 1;
        let mut writer = writer(config);
        let id = instrument().uuid;
        writer.registry.register_instrument(instrument()).unwrap();
        writer.append(id, &[row(0)], Duration::ZERO, 0).unwrap();
        writer.flush_all(Duration::ZERO).unwrap();
        let directory = writer.slots[0].segment.directory.clone();
        fs::write(
            directory.join("segment.meta.tmp"),
            "failed earlier publication",
        )
        .unwrap();
        let error = writer
            .append(id, &[row(1), row(2)], Duration::ZERO, 0)
            .unwrap_err();
        assert!(matches!(
            error,
            StorageError::PartialWrite { accepted: 1, .. }
        ));
        assert!(writer.failure.is_some());
        assert_eq!(writer.stats().buffered_rows, 1);
        assert!(matches!(
            writer.append(id, &[row(3)], Duration::ZERO, 0),
            Err(StorageError::Unavailable)
        ));
        assert_eq!(SegmentMetadata::read(&directory).unwrap().committed_rows, 1);
        recovery::validate_prefix(&directory, &SegmentMetadata::read(&directory).unwrap(), 256)
            .unwrap();
    }
    #[test]
    fn global_buffer_reservations_trigger_early_rotation_before_exceeding_budget() {
        let root = tempfile::tempdir().unwrap();
        let mut config = config(root.path());
        config.storage.memory_budget_mb = 8;
        config.storage.max_active_buffers = 10;
        let mut writer = writer(config);
        let id = instrument().uuid;
        writer.registry.register_instrument(instrument()).unwrap();
        for partition in 0..6 {
            writer
                .append(
                    id,
                    &[row(partition * 86_400_000_000_000)],
                    Duration::ZERO,
                    0,
                )
                .unwrap();
            assert!(writer.slots.len() <= 3);
            assert!(writer.stats().managed_memory_bytes <= 8 * 1_048_576);
        }
        writer.flush_all(Duration::ZERO).unwrap();
    }
    #[test]
    fn physical_size_rotation_includes_variable_payload_and_both_indexes() {
        let root = tempfile::tempdir().unwrap();
        let mut config = config(root.path());
        config.trades.segment.max_rows = 1_000_000;
        config.trades.segment.max_size_mb = 1;
        config.trades.buffer.max_rows = 8192;
        let mut writer = writer(config);
        let id = instrument().uuid;
        writer.registry.register_instrument(instrument()).unwrap();
        let long = Trade::new(
            Timestamp(0),
            Timestamp(0),
            FixedPoint(0),
            FixedPoint(1),
            TradeSide::Buy,
            "x".repeat(256),
            256,
        )
        .unwrap();
        writer
            .append(id, &vec![long; 4000], Duration::ZERO, 0)
            .unwrap();
        assert!(
            writer.slots[0]
                .segment
                .directory
                .parent()
                .unwrap()
                .ends_with("000002")
        );
        let first = writer.slots[0]
            .segment
            .directory
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("000001");
        let (_, metadata) = recovery::selected(&first).unwrap().unwrap();
        assert_eq!(metadata.state, "sealed");
        assert!(metadata.physical_bytes().unwrap() <= 1_048_576);
        writer.flush_all(Duration::ZERO).unwrap();
    }
    #[test]
    fn retention_validates_the_whole_batch_before_acceptance_and_keeps_cutoff_rows() {
        let root = tempfile::tempdir().unwrap();
        let mut config = config(root.path());
        config.trades.retention.enabled = true;
        config.trades.retention.duration = "4ns".to_owned().try_into().unwrap();
        let mut writer = writer(config);
        let id = instrument().uuid;
        writer.registry.register_instrument(instrument()).unwrap();
        assert!(matches!(
            writer.append(id, &[row(6), row(5)], Duration::ZERO, 10),
            Err(StorageError::OutsideRetention)
        ));
        assert!(writer.slots.is_empty());
        writer
            .append(id, &[row(5), row(6)], Duration::ZERO, 9)
            .unwrap();
        writer.apply_retention(10).unwrap();
        assert_eq!(writer.slots.len(), 1);
        // A partly expired segment is retained whole, including its older row.
        assert_eq!(writer.slots[0].buffer.len(), 2);
        writer.apply_retention(11).unwrap();
        assert!(writer.slots.is_empty());
        assert!(writer.catalog.entries.is_empty());
    }
    #[test]
    fn retained_snapshot_reads_disk_and_ram_after_persistent_retirement_and_restart_never_reuses_id()
     {
        let root = tempfile::tempdir().unwrap();
        let config = config(root.path());
        let mut writer = writer(config.clone());
        let id = instrument().uuid;
        writer.registry.register_instrument(instrument()).unwrap();
        writer.append(id, &[row(1)], Duration::ZERO, 0).unwrap();
        writer.flush_all(Duration::ZERO).unwrap();
        writer.append(id, &[row(2)], Duration::ZERO, 0).unwrap();
        let snapshot = writer.capture(id, 0, 10).unwrap();
        let source = writer.catalog.entries[0].directory.clone();
        let segment = source.parent().unwrap().to_path_buf();
        writer.config.trades.retention.duration = "1ns".to_owned().try_into().unwrap();
        writer.apply_retention(4).unwrap();
        assert!(writer.catalog.entries.is_empty());
        assert!(retention::is_retired(&segment).unwrap());
        assert!(source.exists());
        let query = Query {
            from: 0,
            to: 10,
            columns: crate::query::Projection::ALL,
            limit: 10,
            max_bytes: 8192,
            cursor: None,
        };
        assert_eq!(snapshot.scan(query.clone()).unwrap().rows.len(), 2);
        drop(snapshot);
        writer.catalog.cleanup().unwrap();
        assert!(!source.exists());
        drop(writer);
        let engine = StorageEngine::open(config).unwrap();
        assert!(engine.list_segments(id, 0, 10).unwrap().items.is_empty());
        engine.append_trades(id, &[row(3)]).unwrap();
        assert_eq!(
            engine.list_segments(id, 0, 10).unwrap().items[0].id,
            "000002"
        );
        engine.shutdown().unwrap();
    }
    #[test]
    fn retention_wins_over_a_pending_compression_without_breaking_pinned_readers() {
        let root = tempfile::tempdir().unwrap();
        let mut writer = writer(config(root.path()));
        let id = instrument().uuid;
        writer.registry.register_instrument(instrument()).unwrap();
        writer
            .append(id, &[row(2), row(1)], Duration::ZERO, 0)
            .unwrap();
        writer.seal_all(Duration::ZERO).unwrap();
        let snapshot = writer.capture(id, 0, 10).unwrap();
        let source = Arc::clone(&writer.catalog.entries[0]);
        writer.maintenance = MemoryBudget::new(16 * 1_048_576);
        let mut background =
            Background::new(1, 1, Arc::clone(&writer.maintenance), &writer.budget).unwrap();
        assert!(background.schedule(&source, 256, 1, 1_048_576).unwrap());
        assert!(!background.schedule(&source, 256, 1, 1_048_576).unwrap());
        writer.background = Some(background);
        writer.config.trades.retention.duration = "1ns".to_owned().try_into().unwrap();
        writer.apply_retention(4).unwrap();
        writer.finish_background().unwrap();
        assert!(writer.catalog.entries.is_empty());
        assert_eq!(writer.compression_completed, 0);
        let query = Query {
            from: 0,
            to: 10,
            columns: crate::query::Projection::ALL,
            limit: 10,
            max_bytes: 8192,
            cursor: None,
        };
        assert_eq!(snapshot.scan(query).unwrap().rows.len(), 2);
        drop(source);
        drop(snapshot);
        writer.catalog.cleanup().unwrap();
    }
    #[test]
    fn compression_failure_is_visible_without_poisoning_ingestion_or_retrying_forever() {
        let root = tempfile::tempdir().unwrap();
        let mut writer = writer(config(root.path()));
        let id = instrument().uuid;
        writer.registry.register_instrument(instrument()).unwrap();
        writer.append(id, &[row(1)], Duration::ZERO, 0).unwrap();
        writer.seal_all(Duration::ZERO).unwrap();
        let source = Arc::clone(&writer.catalog.entries[0]);
        writer
            .apply_compression(Completed {
                source,
                result: Err(StorageError::Io(std::io::Error::from(
                    std::io::ErrorKind::StorageFull,
                ))),
            })
            .unwrap();
        assert!(writer.failure.is_none());
        assert!(writer.stats().maintenance_error.is_some());
        assert_eq!(
            writer.inspect(id, 0, 10).unwrap().items[0].compression_state,
            "failed"
        );
        writer.append(id, &[row(2)], Duration::ZERO, 0).unwrap();
    }
    #[test]
    fn impossible_codec_configuration_is_rejected_before_root_creation() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("not-created");
        let mut config = config(&path);
        config.trades.compression.enabled = true;
        assert!(StorageEngine::open(config.clone()).is_err());
        assert!(!path.exists());
        config.storage.maintenance_memory_reserve_mb = 8;
        config.storage.memory_budget_mb = 24;
        config.storage.max_open_files = 17;
        assert!(StorageEngine::open(config).is_err());
        assert!(!path.exists());
    }
    #[test]
    fn restart_after_retirement_publication_before_catalog_removal_never_resurrects_files() {
        let root = tempfile::tempdir().unwrap();
        let config = config(root.path());
        let mut writer = writer(config.clone());
        let id = instrument().uuid;
        writer.registry.register_instrument(instrument()).unwrap();
        writer.append(id, &[row(1)], Duration::ZERO, 0).unwrap();
        writer.seal_all(Duration::ZERO).unwrap();
        let directory = writer.catalog.entries[0].directory.clone();
        let segment = directory.parent().unwrap().to_path_buf();
        let evidence = segment.join("gen_000003.tmp");
        fs::create_dir(&evidence).unwrap();
        fs::write(evidence.join("evidence"), b"unpublished").unwrap();
        assert!(
            retention::retire(&segment, &mut |boundary| if boundary
                == retention::Boundary::AfterMarker
            {
                Err(StorageError::Unavailable)
            } else {
                Ok(())
            })
            .is_err()
        );
        assert!(directory.exists());
        assert_eq!(writer.catalog.entries.len(), 1);
        drop(writer);
        let engine = StorageEngine::open(config).unwrap();
        assert!(engine.list_segments(id, 0, 10).unwrap().items.is_empty());
        assert!(!directory.exists());
        assert!(evidence.exists());
        assert!(retention::is_retired(&segment).unwrap());
        engine.shutdown().unwrap();
    }

    #[test]
    fn inspection_snapshot_includes_ram_extrema_and_scoped_flush_leaves_other_instruments_buffered()
    {
        let root = tempfile::tempdir().unwrap();
        let engine = StorageEngine::open(config(root.path())).unwrap();
        let first = instrument();
        let second = market_types::InstrumentMetadata {
            uuid: "019b2a1c-7f10-7000-8000-123456789abd".parse().unwrap(),
            ..first
        };
        engine.register_instrument(first).unwrap();
        engine.register_instrument(second).unwrap();
        engine.append_trades(first.uuid, &[row(0)]).unwrap();
        engine.append_trades(second.uuid, &[row(1)]).unwrap();
        engine.flush_instrument(first.uuid).unwrap();
        let view = engine.inspection_snapshot().unwrap();
        assert_eq!(view.instruments.len(), 2);
        let a = view
            .segments
            .iter()
            .find(|g| g.instrument == first.uuid)
            .unwrap();
        let b = view
            .segments
            .iter()
            .find(|g| g.instrument == second.uuid)
            .unwrap();
        assert_eq!(
            (a.metadata.committed_rows, a.buffered_rows, a.min, a.max),
            (1, 0, Some(0), Some(0))
        );
        assert_eq!(
            (b.metadata.committed_rows, b.buffered_rows, b.min, b.max),
            (0, 1, Some(1), Some(1))
        );
        assert!(engine.reserve_memory(usize::MAX).is_err());
        engine.shutdown().unwrap();
        assert_eq!(view.segments.len(), 2);
    }
    use proptest::prelude::*;
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(16))]
        #[test]
        fn compressed_queries_equal_raw_reference_with_randomized_trades(times in prop::collection::vec(0i64..20,1..20), price in any::<i64>(), quantity in 1i64..=i64::MAX, suffix in "[a-z]{1,20}") {
            let root=tempfile::tempdir().unwrap();let mut config=config(root.path());config.trades.buffer.max_rows=32;config.trades.segment.max_rows=100;
            let mut writer=writer(config);let id=instrument().uuid;writer.registry.register_instrument(instrument()).unwrap();
            let rows=times.iter().enumerate().map(|(i,ts)|Trade::new(Timestamp(*ts),Timestamp(i as i64),FixedPoint(price),FixedPoint(quantity),TradeSide::Unknown,format!("ą-{suffix}-{i}"),256).unwrap()).collect::<Vec<_>>();
            writer.append(id,&rows,Duration::ZERO,0).unwrap();writer.seal_all(Duration::ZERO).unwrap();
            let query=Query{from:0,to:20,columns:crate::query::Projection::ALL,limit:32,max_bytes:65536,cursor:None};
            let old=writer.capture(id,0,20).unwrap();let expected=old.scan(query.clone()).unwrap();
            writer.maintenance=MemoryBudget::new(16*1_048_576);let mut background=Background::new(1,1,Arc::clone(&writer.maintenance),&writer.budget).unwrap();
            prop_assert!(background.schedule(&writer.catalog.entries[0],256,1,1_048_576).unwrap());writer.background=Some(background);writer.finish_background().unwrap();
            prop_assert_eq!(writer.compression_completed,1);
            let compressed_snapshot=writer.capture(id,0,20).unwrap();
            let current=compressed_snapshot.scan(query.clone()).unwrap();prop_assert_eq!(&current.rows,&expected.rows);
            let mut first=query.clone();first.limit=1;let page=old.scan(first.clone()).unwrap();
            if let Some(cursor)=page.next_cursor {first.cursor=Some(cursor);prop_assert!(matches!(compressed_snapshot.scan(first.clone()),Err(StorageError::CursorStale)));prop_assert!(old.scan(first).is_ok());}
            writer.config.trades.retention.duration="1ns".to_owned().try_into().unwrap();writer.apply_retention(21).unwrap();prop_assert!(writer.catalog.entries.is_empty());
            prop_assert_eq!(&compressed_snapshot.scan(query.clone()).unwrap().rows,&expected.rows);prop_assert_eq!(&old.scan(query).unwrap().rows,&expected.rows);
        }
    }
}
