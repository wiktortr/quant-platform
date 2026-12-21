//! Bounded background codec pool. Only the writer may publish CURRENT/catalog.
use crate::{
    Result, StorageError,
    catalog::Generation,
    compression,
    memory::{MemoryBudget, Reservation},
    segment::SegmentMetadata,
};
use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        mpsc::{self, Receiver, SyncSender, TryRecvError},
    },
    thread::{self, JoinHandle},
};
struct Task {
    source: Arc<Generation>,
    max_id: usize,
    level: u64,
    headroom: u64,
    memory: Reservation,
}
pub(crate) struct Completed {
    pub source: Arc<Generation>,
    pub result: Result<(PathBuf, SegmentMetadata)>,
}
pub(crate) struct Background {
    sender: Option<SyncSender<Task>>,
    results: Receiver<Completed>,
    workers: Vec<JoinHandle<()>>,
    pub(crate) pending: Vec<Arc<Generation>>,
    capacity: usize,
    maximum_workspace: usize,
    budget: Arc<MemoryBudget>,
    _memory: Reservation,
}
impl Background {
    pub(crate) fn new(
        workers: usize,
        capacity: usize,
        budget: Arc<MemoryBudget>,
        foreground: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        if workers == 0 || capacity == 0 {
            return Err(StorageError::Invalid(
                "positive maintenance bounds required",
            ));
        }
        let memory = foreground.reserve(
            capacity
                .checked_mul(24_576)
                .and_then(|n| {
                    workers
                        .checked_mul(1_048_576 + 4096)
                        .and_then(|w| n.checked_add(w))
                })
                .ok_or(StorageError::Overflow)?,
        )?;
        let (sender, receiver) = mpsc::sync_channel::<Task>(capacity);
        let receiver = Arc::new(Mutex::new(receiver));
        let (results, completed) = mpsc::sync_channel(capacity);
        let mut handles = Vec::new();
        handles
            .try_reserve_exact(workers)
            .map_err(|_| StorageError::Allocation)?;
        for number in 0..workers {
            let receiver = Arc::clone(&receiver);
            let results = results.clone();
            let budget = Arc::clone(&budget);
            let handle = thread::Builder::new()
                .name(format!("mdse-zstd-{number}"))
                .stack_size(1_048_576)
                .spawn(move || {
                    loop {
                        let task = match receiver.lock() {
                            Ok(r) => r.recv(),
                            Err(_) => break,
                        };
                        let Ok(task) = task else {
                            break;
                        };
                        task.source
                            .compression_status
                            .store(2, std::sync::atomic::Ordering::Release);
                        let result = compression::build(
                            &task.source.directory,
                            &task.source.metadata,
                            task.max_id,
                            task.level,
                            &budget,
                            task.headroom,
                            task.memory,
                            &mut |_| Ok(()),
                        );
                        if results
                            .send(Completed {
                                source: task.source,
                                result,
                            })
                            .is_err()
                        {
                            break;
                        }
                    }
                })?;
            handles.push(handle);
        }
        let mut pending = Vec::new();
        pending
            .try_reserve_exact(capacity)
            .map_err(|_| StorageError::Allocation)?;
        Ok(Self {
            sender: Some(sender),
            results: completed,
            workers: handles,
            pending,
            capacity,
            maximum_workspace: budget.available().saturating_sub(1_048_576),
            budget,
            _memory: memory,
        })
    }
    pub(crate) fn schedule(
        &mut self,
        source: &Arc<Generation>,
        max_id: usize,
        level: u64,
        headroom: u64,
    ) -> Result<bool> {
        if self.pending.len() == self.capacity
            || self
                .pending
                .iter()
                .any(|g| g.instrument == source.instrument && g.key == source.key)
        {
            return Ok(false);
        }
        let size = compression::workspace(&source.metadata, max_id)?;
        if size > self.maximum_workspace {
            return Err(StorageError::Limit("stored block exceeds codec workspace"));
        }
        // Leave progress space for bounded external sealing on the writer owner.
        if self
            .budget
            .available()
            .checked_sub(size)
            .is_none_or(|n| n < 1_048_576)
        {
            return Ok(false);
        }
        let memory = self.budget.reserve(size)?;
        let task = Task {
            source: Arc::clone(source),
            max_id,
            level,
            headroom,
            memory,
        };
        source
            .compression_status
            .store(1, std::sync::atomic::Ordering::Release);
        match self
            .sender
            .as_ref()
            .ok_or(StorageError::ShuttingDown)?
            .try_send(task)
        {
            Ok(()) => {
                self.pending.push(Arc::clone(source));
                Ok(true)
            }
            Err(mpsc::TrySendError::Full(_)) => {
                source
                    .compression_status
                    .store(0, std::sync::atomic::Ordering::Release);
                Ok(false)
            }
            Err(mpsc::TrySendError::Disconnected(_)) => Err(StorageError::Unavailable),
        }
    }
    pub(crate) fn next(&mut self) -> Result<Option<Completed>> {
        match self.results.try_recv() {
            Ok(done) => {
                self.pending.retain(|g| !Arc::ptr_eq(g, &done.source));
                Ok(Some(done))
            }
            Err(TryRecvError::Empty) => Ok(None),
            Err(TryRecvError::Disconnected) => Err(StorageError::Unavailable),
        }
    }
    /// Drain while workers complete, so bounded result queues cannot deadlock join.
    pub(crate) fn finish(&mut self) -> Result<Vec<Completed>> {
        self.sender.take();
        let mut result = Vec::new();
        result
            .try_reserve_exact(self.pending.len())
            .map_err(|_| StorageError::Allocation)?;
        while !self.pending.is_empty() {
            let done = self.results.recv().map_err(|_| StorageError::Unavailable)?;
            self.pending.retain(|g| !Arc::ptr_eq(g, &done.source));
            result.push(done);
        }
        for handle in self.workers.drain(..) {
            handle.join().map_err(|_| StorageError::Unavailable)?;
        }
        Ok(result)
    }
}
impl Drop for Background {
    fn drop(&mut self) {
        self.sender.take(); // Dropping results disconnects blocked sends; task pins retain root ownership.
    }
}

pub(crate) fn eligible(metadata: &SegmentMetadata, now: i64, delay: u64) -> bool {
    metadata.state == "sealed"
        && metadata.codec == "none"
        && metadata
            .sealed_at_ns
            .is_some_and(|at| i128::from(now) - i128::from(at) >= i128::from(delay))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn eligibility_uses_sealing_time_and_never_queues_compressed_or_active_data() {
        let mut m = SegmentMetadata::empty(std::num::NonZeroU64::new(1).unwrap(), 0, 1).unwrap();
        m.sealed_at_ns = Some(10);
        assert!(!eligible(&m, 20, 10));
        m.state = "sealed".into();
        assert!(!eligible(&m, 19, 10));
        assert!(eligible(&m, 20, 10));
        assert!(!eligible(&m, i64::MIN, 0));
        m.codec = "zstd".into();
        assert!(!eligible(&m, 20, 0));
    }
    #[test]
    fn queue_and_thread_reservations_fail_before_spawn() {
        assert!(Background::new(0, 1, MemoryBudget::new(100), &MemoryBudget::new(100)).is_err());
        assert!(Background::new(1, 0, MemoryBudget::new(100), &MemoryBudget::new(100)).is_err());
        let foreground = MemoryBudget::new(4096);
        assert!(Background::new(1, 1, MemoryBudget::new(100), &foreground).is_err());
        assert_eq!(foreground.used(), 0);
    }
}
