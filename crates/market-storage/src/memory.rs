use crate::{Result, StorageError};
use std::sync::{
    Arc,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};

pub(crate) struct MemoryBudget {
    limit: usize,
    floor: usize,
    used: AtomicUsize,
    disk_reserved: AtomicU64,
}
pub(crate) struct Reservation {
    budget: Arc<MemoryBudget>,
    bytes: usize,
}
pub(crate) struct DiskReservation {
    budget: Arc<MemoryBudget>,
    bytes: u64,
}
impl Drop for DiskReservation {
    fn drop(&mut self) {
        self.budget
            .disk_reserved
            .fetch_sub(self.bytes, Ordering::AcqRel);
    }
}
impl MemoryBudget {
    /// Associated shared temporary-disk pool; all owner/codec maintenance uses
    /// this same budget, preventing concurrent preflights from overbooking.
    pub(crate) fn reserve_disk(
        self: &Arc<Self>,
        available: u64,
        planned: u64,
        headroom: u64,
    ) -> Result<DiskReservation> {
        let usable = available
            .checked_sub(headroom)
            .ok_or(StorageError::Limit("insufficient temporary disk space"))?;
        self.disk_reserved
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(planned).filter(|n| *n <= usable)
            })
            .map_err(|_| StorageError::Limit("temporary disk reservation backpressure"))?;
        Ok(DiskReservation {
            budget: Arc::clone(self),
            bytes: planned,
        })
    }

    pub(crate) fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            floor: 0,
            used: AtomicUsize::new(0),
            disk_reserved: AtomicU64::new(0),
        })
    }
    pub(crate) fn with_floor(limit: usize, floor: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            floor,
            used: AtomicUsize::new(0),
            disk_reserved: AtomicU64::new(0),
        })
    }
    pub(crate) fn reserve_critical(self: &Arc<Self>, bytes: usize) -> Result<Reservation> {
        self.reserve_to(bytes, self.limit)
    }
    pub(crate) fn reserve(self: &Arc<Self>, bytes: usize) -> Result<Reservation> {
        self.reserve_to(bytes, self.limit.saturating_sub(self.floor))
    }
    fn reserve_to(self: &Arc<Self>, bytes: usize, limit: usize) -> Result<Reservation> {
        self.used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes).filter(|n| *n <= limit)
            })
            .map_err(|_| StorageError::Limit("managed memory backpressure"))?;
        Ok(Reservation {
            budget: Arc::clone(self),
            bytes,
        })
    }
    pub(crate) fn available(&self) -> usize {
        self.limit
            .saturating_sub(self.floor)
            .saturating_sub(self.used())
    }
    pub(crate) fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reservations_release_and_reject_overflow_without_consuming_capacity() {
        let budget = MemoryBudget::new(100);
        let permit = budget.reserve(60).unwrap();
        assert!(budget.reserve(41).is_err());
        assert!(budget.reserve(usize::MAX).is_err());
        assert_eq!(budget.used(), 60);
        drop(permit);
        assert_eq!(budget.used(), 0);
        assert!(budget.reserve(100).is_ok());
    }
    #[test]
    fn concurrent_reservations_cannot_exceed_budget() {
        let budget = MemoryBudget::new(16);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let budget = &budget;
                scope.spawn(move || {
                    for _ in 0..100 {
                        if let Ok(_permit) = budget.reserve(9) {
                            assert!(budget.used() <= 16);
                        }
                    }
                });
            }
        });
        assert_eq!(budget.used(), 0);
    }
    #[test]
    fn query_allocations_leave_critical_publication_headroom() {
        let budget = MemoryBudget::with_floor(100, 20);
        let normal = budget.reserve(80).unwrap();
        assert!(budget.reserve(1).is_err());
        let critical = budget.reserve_critical(20).unwrap();
        assert!(budget.reserve_critical(1).is_err());
        drop(normal);
        assert_eq!(budget.available(), 60);
        drop(critical);
        assert_eq!(budget.used(), 0);
    }
    #[test]
    fn concurrent_disk_plans_cannot_overbook_and_release_on_failure() {
        let budget = MemoryBudget::new(1);
        let first = budget.reserve_disk(100, 60, 10).unwrap();
        assert!(budget.reserve_disk(100, 31, 10).is_err());
        assert!(budget.reserve_disk(0, 0, 1).is_err());
        let second = budget.reserve_disk(100, 30, 10).unwrap();
        drop(first);
        drop(second);
        assert!(budget.reserve_disk(100, 90, 10).is_ok());
        assert!(budget.reserve_disk(100, u64::MAX, 0).is_err());
    }
}
