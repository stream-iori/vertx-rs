//! Per-address connection limits survive rebinding while old sockets are alive.
use crate::{Result, VertxError};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::{Arc, Weak};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

// Protected by the listener registry lock so checking and binding are atomic.
#[derive(Default)]
pub(super) struct PortBudgets {
    by_addr: HashMap<SocketAddr, Weak<PortBudget>>,
}

impl PortBudgets {
    pub(super) fn retained(&mut self, addr: SocketAddr) -> Option<Arc<PortBudget>> {
        self.by_addr.retain(|_, budget| budget.strong_count() != 0);
        self.by_addr.get(&addr).and_then(Weak::upgrade)
    }

    pub(super) fn create(&mut self, addr: SocketAddr, limit: NonZeroUsize) -> Arc<PortBudget> {
        let budget = Arc::new(PortBudget::new(limit));
        self.by_addr.insert(addr, Arc::downgrade(&budget));
        budget
    }
}

pub(super) struct PortBudget {
    pub(super) limit: NonZeroUsize,
    capacity: Arc<Semaphore>,
}

impl PortBudget {
    pub(super) fn validate_limit(limit: NonZeroUsize) -> Result<()> {
        if limit.get() > Semaphore::MAX_PERMITS {
            return Err(VertxError::InvalidOptions(
                "TCP connection limit exceeds Semaphore::MAX_PERMITS".into(),
            ));
        }
        Ok(())
    }

    fn new(limit: NonZeroUsize) -> Self {
        Self {
            limit,
            capacity: Arc::new(Semaphore::new(limit.get())),
        }
    }

    pub(super) async fn acquire(self: &Arc<Self>) -> PortPermit {
        let capacity = self
            .capacity
            .clone()
            .acquire_owned()
            .await
            .expect("the port capacity semaphore is never closed");
        PortPermit {
            _capacity: capacity,
            _budget: self.clone(),
        }
    }
}

pub(super) struct PortPermit {
    _capacity: OwnedSemaphorePermit,
    // Keep the address budget available to a replacement listener while this socket lives.
    _budget: Arc<PortBudget>,
}

#[cfg(test)]
mod tests {
    use super::PortBudgets;
    use std::num::NonZeroUsize;
    use std::sync::Arc;

    #[tokio::test]
    async fn permit_keeps_the_address_budget_alive_until_the_socket_is_released() {
        let mut budgets = PortBudgets::default();
        let addr = "127.0.0.1:8080".parse().unwrap();
        let budget = budgets.create(addr, NonZeroUsize::MIN);
        let permit = budget.acquire().await;
        let original = Arc::downgrade(&budget);
        drop(budget);

        let retained = budgets.retained(addr).unwrap();
        assert!(Arc::ptr_eq(&original.upgrade().unwrap(), &retained));
        assert!(futures::poll!(std::pin::pin!(retained.acquire())).is_pending());
        drop(permit);
        drop(retained);
        assert!(budgets.retained(addr).is_none());
    }
}
