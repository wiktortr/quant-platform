//! One bounded owner thread; no HTTP/runtime dependency and no global I/O mutex.
use crate::{
    Registration, Registry, Result, StorageConfig, StorageError, TradesConfig,
    active::ActiveSegment,
    buffer::ColumnBuffer,
    filesystem,
    memory::{MemoryBudget, Reservation},
    recovery,
    segment::SegmentMetadata,
};
use market_types::{InstrumentId, InstrumentMetadata, Trade};
use std::{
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
            || trades.schema_version != 1
            || trades.format_version != 1
            || trades.partitioning.timezone != "UTC"
            || !trades.segment.sort_on_seal
            || self.storage.max_open_files < 16
            || self.storage.max_mapped_files == 0
            || !matches!(self.storage.read_mode.as_str(), "mmap" | "buffered")
            || maintenance < self.workspace_bytes()?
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
        let ingress = foreground
            .checked_sub(fixed)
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
}
struct Payload {
    rows: Vec<Trade>,
    _global: Reservation,
    _ingress: Reservation,
}
enum Command {
    Register(InstrumentMetadata, SyncSender<Result<Registration>>),
    Metadata(InstrumentId, SyncSender<Result<InstrumentMetadata>>),
    Append(InstrumentId, Payload, SyncSender<Result<usize>>),
    Flush(SyncSender<Result<()>>),
    Stats(SyncSender<Result<EngineStats>>),
    Shutdown(SyncSender<Result<()>>),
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
        let (limit, fixed, ingress_limit) = config.validate()?;
        let budget = MemoryBudget::new(limit);
        let maintenance = MemoryBudget::new(
            usize::try_from(crate::mib_bytes(
                config.storage.maintenance_memory_reserve_mb,
            )?)
            .map_err(|_| StorageError::Overflow)?,
        );
        let workspace_bytes = config.workspace_bytes()?;
        let workspace = maintenance.reserve(workspace_bytes)?;
        let fixed_permit = budget.reserve(fixed)?;
        let registry = Registry::open(
            &config.storage.data_dir,
            i64::try_from(config.trades.partitioning.interval.get())
                .map_err(|_| StorageError::Overflow)?,
        )?;
        recovery::startup(
            &registry,
            usize::try_from(config.trades.max_trade_id_bytes)
                .map_err(|_| StorageError::Overflow)?,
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
        let writer = Writer {
            registry,
            slots,
            budget: Arc::clone(&budget),
            limit,
            config: config.clone(),
            failure: None,
            _fixed: fixed_permit,
            _workspace: workspace,
            workspace_bytes,
        };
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
                .checked_add(row.trade_id().len())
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
            owned.push(Trade::new(
                row.exchange_ts(),
                row.receive_ts(),
                row.price(),
                row.quantity(),
                row.side(),
                trade_id,
                self.config.trades.max_trade_id_bytes as usize,
            )?);
        }
        self.submit(|reply| {
            Command::Append(
                id,
                Payload {
                    rows: owned,
                    _global: global,
                    _ingress: ingress,
                },
                reply,
            )
        })
    }
    pub fn flush(&self) -> Result<()> {
        self.submit(Command::Flush)
    }
    pub fn stats(&self) -> Result<EngineStats> {
        self.submit(Command::Stats)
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
    created: Duration,
    flushed: Duration,
    _memory: Reservation,
}
struct Writer {
    registry: Registry,
    slots: Vec<Slot>,
    budget: Arc<MemoryBudget>,
    limit: usize,
    config: EngineConfig,
    failure: Option<String>,
    _fixed: Reservation,
    _workspace: Reservation,
    workspace_bytes: usize,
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
    fn flush_slot(&mut self, index: usize, now: Duration) -> Result<()> {
        let slot = &mut self.slots[index];
        slot.segment
            .flush(&mut slot.buffer, self.config.storage.sync_on_flush)?;
        slot.flushed = now;
        Ok(())
    }
    fn retire(&mut self, index: usize, now: Duration) -> Result<()> {
        self.flush_slot(index, now)?;
        self.slots[index].segment.stop_assigning()?;
        self.slots.swap_remove(index);
        Ok(())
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
                    if name.ends_with(".tmp") {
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
            created: now,
            flushed: now,
            _memory: memory,
        });
        Ok(self.slots.len() - 1)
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
        for (accepted, trade) in rows.iter().enumerate() {
            let result = self.append_one(id, trade, now, unix);
            if let Err(error) = result {
                if !matches!(error, StorageError::Limit(_) | StorageError::Invalid(_)) {
                    self.fail(&error);
                }
                return Err(StorageError::PartialWrite {
                    accepted,
                    source: Box::new(error),
                });
            }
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
            .and_then(|n| n.checked_add(41 + trade.trade_id().len() as u64))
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
        self.slots[index].buffer.push(trade)
    }
    fn flush_all(&mut self, now: Duration) -> Result<()> {
        self.ensure_available()?;
        for index in 0..self.slots.len() {
            self.flush_slot(index, now)?;
        }
        Ok(())
    }
    fn tick(&mut self, now: Duration) -> Result<()> {
        self.ensure_available()?;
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
    fn stats(&self) -> EngineStats {
        EngineStats {
            active_buffers: self.slots.len(),
            buffered_rows: self.slots.iter().map(|s| s.buffer.len() as u64).sum(),
            managed_memory_bytes: self.budget.used() + self.workspace_bytes,
            foreground_limit_bytes: self.limit,
            maintenance_reserved_bytes: self.workspace_bytes,
            failure: self.failure.clone(),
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
            .min(writer.config.trades.segment.max_duration.get()),
    );
    loop {
        let envelope = match receiver.recv_timeout(period) {
            Ok(message) => Some(message),
            Err(mpsc::RecvTimeoutError::Timeout) => None,
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                let _ = writer.flush_all(origin.elapsed());
                break;
            }
        };
        if let Some(envelope) = envelope {
            match envelope.command {
                Command::Register(metadata, reply) => {
                    let result = writer
                        .ensure_available()
                        .and_then(|()| writer.registry.register_instrument(metadata));
                    let _ = reply.send(result);
                }
                Command::Metadata(id, reply) => {
                    let _ = reply.send(writer.registry.instrument_metadata(id));
                }
                Command::Append(id, payload, reply) => {
                    let result = unix_now()
                        .and_then(|unix| writer.append(id, &payload.rows, origin.elapsed(), unix));
                    let _ = reply.send(result);
                }
                Command::Flush(reply) => {
                    let result = writer.flush_all(origin.elapsed());
                    if let Err(ref error) = result {
                        writer.fail(error);
                    }
                    let _ = reply.send(result);
                }
                Command::Stats(reply) => {
                    let _ = reply.send(Ok(writer.stats()));
                }
                Command::Shutdown(reply) => {
                    let result = writer.flush_all(origin.elapsed());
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
        let mut slots = Vec::new();
        slots.reserve_exact(config.storage.max_active_buffers as usize);
        Writer {
            registry,
            slots,
            limit,
            _fixed: budget.reserve(fixed).unwrap(),
            _workspace: maintenance.reserve(workspace_bytes).unwrap(),
            budget,
            config,
            failure: None,
            workspace_bytes,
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
        assert_eq!(metadata.committed_rows, 3);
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
        assert_eq!(old.state, "sealing");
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
        assert_eq!(metadata.state, "sealing");
        assert!(metadata.physical_bytes().unwrap() <= 1_048_576);
        writer.flush_all(Duration::ZERO).unwrap();
    }
}
