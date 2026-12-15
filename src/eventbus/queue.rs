use super::route::SubscriptionOwner;
use super::trace::MessageTrace;
use crate::diagnostics::QueueStats;
use crate::scope::InstanceAdmission;
use crate::{Result, TaskId, VertxError};
use std::mem::DropGuard;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;

// The top two bits seal admission and distinguish explicit unregistration.
// The remaining bits count commits, never reservations or blocked senders.
const CLOSED: usize = 1 << (usize::BITS - 1);
const UNREGISTERED: usize = CLOSED >> 1;
const COUNT: usize = UNREGISTERED - 1;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum QueueClosure {
    Unregistered,
    Closed,
}

type Retire = Box<dyn FnOnce() + Send>;

// Consumers read the closure flag repeatedly but never touch the number
// of commits. Keep that producer-only traffic on a separate cache line.
#[repr(align(128))]
struct Commits(AtomicUsize);

/// A consumer can hold this without keeping a sender alive.
pub(super) struct QueueState {
    pub(super) sole: AtomicBool,
    cancel: CancellationToken,
    instance: InstanceAdmission,
    stopping: Arc<AtomicBool>,
    reader: AtomicU64,
    sends_finished: Notify,
    retire: Mutex<Option<Retire>>,
    stats: Option<Arc<QueueStats>>,
    inactive: AtomicBool,
    commits: Commits,
}

impl QueueState {
    #[inline]
    pub(super) fn dequeued(&self) {
        if let Some(stats) = &self.stats {
            stats.dequeued();
        }
    }

    // Under the route lock. No wakeups or dropping user state here.
    pub(super) fn mark_inactive(&self, closure: QueueClosure) {
        self.commits.0.fetch_or(
            match closure {
                QueueClosure::Unregistered => UNREGISTERED,
                QueueClosure::Closed => CLOSED,
            },
            Ordering::AcqRel,
        );
        self.inactive.store(true, Ordering::Release);
    }

    pub(super) fn cancel(&self) {
        self.cancel.cancel();
        if self.commits.0.load(Ordering::Acquire) & COUNT == 0 {
            self.finish();
        }
    }

    fn finish(&self) {
        let retire = self
            .retire
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(retire) = retire {
            retire();
        }
        self.sends_finished.notify_one();
    }

    pub(super) fn on_close(&self, retire: impl FnOnce() + Send + 'static) {
        let mut slot = self
            .retire
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = self.commits.0.load(Ordering::Acquire);
        if state & !COUNT != 0 && state & COUNT == 0 {
            drop(slot);
            retire();
        } else {
            *slot = Some(Box::new(retire));
        }
    }

    #[inline]
    pub(super) fn reader(&self, task: Option<TaskId>) {
        let id = task.map_or(0, |id| id.0);
        if self.reader.load(Ordering::Relaxed) != id {
            self.reader.store(id, Ordering::Release);
        }
    }

    pub(super) fn cancelled(&self) -> impl Future<Output = ()> + use<'_> {
        self.cancel.cancelled()
    }

    pub(super) fn closure(&self) -> Option<QueueClosure> {
        match self.commits.0.load(Ordering::Acquire) & !COUNT {
            UNREGISTERED => Some(QueueClosure::Unregistered),
            0 => None,
            _ => Some(QueueClosure::Closed),
        }
    }

    fn stopping(&self) -> bool {
        self.stopping.load(Ordering::Acquire) || self.instance.is_closed()
    }

    #[inline]
    pub(super) fn can_start(&self) -> bool {
        !self.inactive.load(Ordering::Acquire) && !self.stopping()
    }

    #[inline]
    fn begin_send(&self) -> Option<SendGuard<'_>> {
        self.commits
            .0
            .try_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                (state < COUNT).then_some(state + 1)
            })
            .ok()?;
        let guard = SendGuard(self);
        // Stop can precede route removal. Check after acquiring a counted
        // commit so cleanup will join every send that passes this check.
        if self.stopping() {
            return None;
        }
        Some(guard)
    }

    pub(super) async fn wait_for_sends(&self) {
        while self.commits.0.load(Ordering::Acquire) & COUNT != 0 {
            self.sends_finished.notified().await;
        }
    }
}

struct SendGuard<'a>(&'a QueueState);

impl Drop for SendGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        let prev = self.0.commits.0.fetch_sub(1, Ordering::AcqRel);
        if prev & !COUNT != 0 && prev & COUNT == 1 {
            self.0.finish();
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum ConsumerTask {
    Handler { id: TaskId, serial: bool },
    Pull,
}

pub(super) struct QueueSender<M> {
    tx: mpsc::Sender<M>,
    pub(super) state: Arc<QueueState>,
    consumer: ConsumerTask,
    pub(super) address: Arc<str>,
}

impl<M> QueueSender<M> {
    pub(super) fn waits_for_self(&self, request: bool) -> bool {
        let Some(current) = crate::context::current_task_id() else {
            return false;
        };
        match self.consumer {
            ConsumerTask::Handler { id, serial } => current == id && (!request || serial),
            ConsumerTask::Pull => self.state.reader.load(Ordering::Acquire) == current.0,
        }
    }

    pub(super) fn channel(
        address: &str,
        capacity: usize,
        owner: SubscriptionOwner,
        instance: InstanceAdmission,
        cancel: CancellationToken,
        stats: Option<Arc<QueueStats>>,
    ) -> (Self, mpsc::Receiver<M>) {
        let (tx, rx) = mpsc::channel(capacity);
        let sender = Self {
            tx,
            state: Arc::new(QueueState {
                sole: AtomicBool::new(false),
                cancel,
                instance,
                stopping: owner.stopping,
                inactive: AtomicBool::new(false),
                commits: Commits(AtomicUsize::new(0)),
                reader: AtomicU64::new(0),
                retire: Mutex::default(),
                sends_finished: Notify::new(),
                stats,
            }),
            consumer: owner.task,
            address: address.into(),
        };
        (sender, rx)
    }

    #[cold]
    fn closed_error(&self) -> VertxError {
        if self.state.instance.is_closed() {
            VertxError::VertxClosed
        } else {
            VertxError::ChannelClosed(self.address.to_string())
        }
    }

    #[inline]
    fn immediate(&self) -> Result<Option<mpsc::Permit<'_, M>>> {
        self.check_capacity(self.tx.try_reserve())
    }

    fn check_capacity<P, T>(
        &self,
        result: std::result::Result<P, TrySendError<T>>,
    ) -> Result<Option<P>> {
        match result {
            Ok(permit) => Ok(Some(permit)),
            Err(TrySendError::Full(_)) if self.state.can_start() => {
                if let Some(stats) = &self.state.stats {
                    stats.full();
                }
                Ok(None)
            }
            Err(_) => Err(self.closed_error()),
        }
    }

    #[cold]
    async fn wait<P, E>(
        &self,
        request: bool,
        reserve: impl Future<Output = std::result::Result<P, E>>,
    ) -> Result<P> {
        if self.waits_for_self(request) {
            return Err(VertxError::WouldDeadlock);
        }
        let _waiting = self.state.stats.as_ref().map(|stats| {
            stats.waiting.fetch_add(1, Ordering::Relaxed);
            DropGuard::new(stats, |s| {
                s.waiting.fetch_sub(1, Ordering::Relaxed);
            })
        });
        tokio::select! {
            biased;
            () = self.state.cancelled() => Err(self.closed_error()),
            result = reserve => result.map_err(|_| self.closed_error()),
        }
    }

    #[inline]
    pub(super) async fn send(&self, message: M, trace: &MessageTrace) -> Result<()> {
        let permit = match self.immediate()? {
            Some(p) => p,
            None => self.wait(false, self.tx.reserve()).await?,
        };
        self.commit(|message| permit.send(message), message, trace)
            .map_err(|_| self.closed_error())
    }

    // These paths can execute user code (Clone, tracing) or construct a
    // reply channel between acquiring a slot and committing the message.
    pub(super) async fn reserve(&self) -> Result<Reservation<'_, M>> {
        tokio::task::consume_budget().await;
        let permit = match self.immediate()? {
            Some(p) => p,
            None => self.wait(true, self.tx.reserve()).await?,
        };
        self.reservation(permit)
    }

    pub(super) fn try_reserve(&self) -> Result<Option<Reservation<'_, M>>> {
        self.immediate()?.map(|p| self.reservation(p)).transpose()
    }

    fn reservation<'a>(&'a self, permit: mpsc::Permit<'a, M>) -> Result<Reservation<'a, M>> {
        self.check_reservation()?;
        Ok(Reservation {
            sender: self,
            count: ReservationCount::new(self.state.stats.as_deref()),
            permit,
        })
    }

    pub(super) async fn reserve_owned(self: Arc<Self>) -> Result<OwnedReservation<M>> {
        tokio::task::consume_budget().await;
        let permit = match self.check_capacity(self.tx.clone().try_reserve_owned())? {
            Some(permit) => permit,
            None => self.wait(false, self.tx.clone().reserve_owned()).await?,
        };
        self.check_reservation()?;
        Ok(OwnedReservation {
            count: ReservationCount::new(self.state.stats.clone()),
            sender: self,
            permit,
        })
    }

    fn check_reservation(&self) -> Result<()> {
        if !self.state.can_start() {
            return Err(self.closed_error());
        }
        Ok(())
    }

    #[inline]
    fn commit(
        &self,
        deliver: impl FnOnce(M),
        message: M,
        trace: &MessageTrace,
    ) -> std::result::Result<(), M> {
        let Some(sending) = self.state.begin_send() else {
            return Err(message);
        };
        if let Some(trace) = trace {
            trace.mark_enqueued();
        }
        if let Some(stats) = &self.state.stats {
            stats.sent.fetch_add(1, Ordering::Relaxed);
        }
        deliver(message);
        drop(sending);
        if let Some(trace) = trace {
            trace.enqueued();
        }
        Ok(())
    }
}

// Release the count before returning capacity or waking a receiver. The
// borrowed path only needs a reference, the owned path can outlive the route.
struct ReservationCount<S: Deref<Target = QueueStats>>(Option<S>);

impl<S: Deref<Target = QueueStats>> ReservationCount<S> {
    fn new(stats: Option<S>) -> Self {
        if let Some(stats) = &stats {
            stats.reserved.fetch_add(1, Ordering::Relaxed);
        }
        Self(stats)
    }
}

impl<S: Deref<Target = QueueStats>> Drop for ReservationCount<S> {
    fn drop(&mut self) {
        if let Some(stats) = &self.0 {
            stats.reserved.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

pub(super) struct Reservation<'a, M> {
    sender: &'a QueueSender<M>,
    count: ReservationCount<&'a QueueStats>,
    permit: mpsc::Permit<'a, M>,
}

impl<M> Reservation<'_, M> {
    pub(super) fn send_recover(
        self,
        message: M,
        trace: &MessageTrace,
    ) -> std::result::Result<(), M> {
        let Self {
            sender,
            count,
            permit,
        } = self;
        drop(count);
        sender.commit(|message| permit.send(message), message, trace)
    }

    pub(super) fn send(self, message: M, trace: &MessageTrace) -> Result<()> {
        let sender = self.sender;
        self.send_recover(message, trace)
            .map_err(|_| sender.closed_error())
    }
}

// Holding a slot does not start a commit. Shutdown can retire the inbox
// even when a producer holds a permit indefinitely.
pub(super) struct OwnedReservation<M> {
    sender: Arc<QueueSender<M>>,
    count: ReservationCount<Arc<QueueStats>>,
    permit: mpsc::OwnedPermit<M>,
}

impl<M> OwnedReservation<M> {
    pub(super) fn address(&self) -> &Arc<str> {
        &self.sender.address
    }

    pub(super) fn send(self, message: M, trace: &MessageTrace) -> Result<()> {
        let Self {
            sender,
            count,
            permit,
        } = self;
        drop(count);
        sender
            .commit(
                |message| {
                    permit.send(message);
                },
                message,
                trace,
            )
            .map_err(|_| sender.closed_error())
    }
}
