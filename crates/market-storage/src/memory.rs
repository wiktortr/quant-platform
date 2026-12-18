use crate::{Result, StorageError};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

pub(crate) struct MemoryBudget {
    limit: usize,
    used: AtomicUsize,
}
pub(crate) struct Reservation {
    budget: Arc<MemoryBudget>,
    bytes: usize,
}
impl MemoryBudget {
    pub(crate) fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            used: AtomicUsize::new(0),
        })
    }
    pub(crate) fn reserve(self: &Arc<Self>, bytes: usize) -> Result<Reservation> {
        self.used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes).filter(|n| *n <= self.limit)
            })
            .map_err(|_| StorageError::Limit("managed memory backpressure"))?;
        Ok(Reservation {
            budget: Arc::clone(self),
            bytes,
        })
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
}
