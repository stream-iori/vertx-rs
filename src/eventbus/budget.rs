//! Per-subscription cooperation between consecutive mailbox reads.
use std::task::{Context, Poll};

pub(super) trait ReceiveBudget {
    fn poll_next<T>(
        &mut self,
        cx: &mut Context<'_>,
        receive: impl FnOnce(&mut Context<'_>) -> Poll<Option<T>>,
    ) -> Poll<Option<T>>;
}

// Tokio already budgets mailbox polls on the EventLoop.
pub(super) struct EventLoopBudget;

impl ReceiveBudget for EventLoopBudget {
    #[inline]
    fn poll_next<T>(
        &mut self,
        cx: &mut Context<'_>,
        receive: impl FnOnce(&mut Context<'_>) -> Poll<Option<T>>,
    ) -> Poll<Option<T>> {
        receive(cx)
    }
}

const WORKER_BATCH: u8 = 64;

#[derive(Default)]
pub(super) struct WorkerBudget {
    received: u8,
}

impl ReceiveBudget for WorkerBudget {
    #[inline]
    fn poll_next<T>(
        &mut self,
        cx: &mut Context<'_>,
        receive: impl FnOnce(&mut Context<'_>) -> Poll<Option<T>>,
    ) -> Poll<Option<T>> {
        // Yield before taking another message. A pending or cancelled receive
        // (including a select! branch that loses) never consumes a slot.
        if self.received == WORKER_BATCH {
            self.received = 0;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let item = receive(cx);
        if matches!(item, Poll::Ready(Some(_))) {
            self.received += 1;
        }
        item
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Wake, Waker};

    #[derive(Default)]
    struct Wakes(AtomicUsize);

    impl Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn worker_yields_before_the_next_read_and_replenishes_its_budget() {
        let wakes = Arc::new(Wakes::default());
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        let mut budget = WorkerBudget::default();
        for batch in 1..=2 {
            for i in 0..WORKER_BATCH {
                assert_eq!(
                    budget.poll_next(&mut cx, |_| Poll::Ready(Some(i))),
                    Poll::Ready(Some(i))
                );
            }
            assert_eq!(wakes.0.load(Ordering::Relaxed), batch - 1);
            assert!(
                budget
                    .poll_next::<()>(&mut cx, |_| panic!("read before yield"))
                    .is_pending()
            );
            assert_eq!(wakes.0.load(Ordering::Relaxed), batch);
        }
    }

    #[test]
    fn pending_and_cancelled_reads_do_not_spend_budget() {
        let mut budget = WorkerBudget::default();
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..WORKER_BATCH {
            assert!(
                budget
                    .poll_next::<()>(&mut cx, |_| Poll::Pending)
                    .is_pending()
            );
            assert_eq!(
                budget.poll_next::<()>(&mut cx, |_| Poll::Ready(None)),
                Poll::Ready(None)
            );
        }
        assert_eq!(budget.received, 0);
    }

    #[tokio::test]
    async fn losing_select_branch_does_not_spend_budget() {
        let mut budget = WorkerBudget::default();
        tokio::select! {
            biased;
            _ = std::future::poll_fn(|cx| budget.poll_next::<()>(cx, |_| Poll::Pending)) => unreachable!(),
            () = std::future::ready(()) => {}
        }
        assert_eq!(budget.received, 0);
    }

    #[test]
    fn event_loop_delegates_without_an_extra_yield() {
        assert_eq!(size_of::<EventLoopBudget>(), 0);
        let mut cx = Context::from_waker(Waker::noop());
        for i in 0..=WORKER_BATCH {
            assert_eq!(
                EventLoopBudget.poll_next(&mut cx, |_| Poll::Ready(Some(i))),
                Poll::Ready(Some(i))
            );
        }
    }
}
