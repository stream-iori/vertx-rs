use super::envelope::Queued;
use crate::diagnostics::QueueStats;
use crate::{Result, TaskId, VertxError};
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

/// Shared queue status. A consumer can hold this without keeping a sender alive.
pub(super) struct QueueState {
    cancel: CancellationToken,
    admission: Mutex<Admission>,
    sends_finished: Notify,
    stats: Option<Arc<QueueStats>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum QueueClosure {
    Unregistered,
    Closed,
}

#[derive(Default)]
struct Admission {
    closure: Option<QueueClosure>,
    sending: usize,
    // A pull receiver may be kept outside the deployment after it stops.
    // The typed inbox is released by the last committed send or by close.
    retire: Option<Box<dyn FnOnce() + Send>>,
    reader: Option<TaskId>,
}

impl QueueState {
    pub(super) fn cancellation(&self) -> Pin<Box<WaitForCancellationFutureOwned>> {
        Box::pin(self.cancel.clone().cancelled_owned())
    }

    pub(super) fn dequeued(&self) {
        if let Some(stats) = &self.stats {
            stats.queued.fetch_sub(1, Ordering::Relaxed);
        }
    }

    pub(super) fn mark_inactive(&self, closure: QueueClosure) {
        self.admission.lock().unwrap().closure = Some(closure);
    }

    pub(super) fn cancel(&self) {
        self.cancel.cancel();
        let retire = {
            let mut state = self.admission.lock().unwrap();
            if state.sending == 0 {
                state.retire.take()
            } else {
                None
            }
        };
        if let Some(retire) = retire {
            retire();
        }
    }

    pub(super) fn on_close(&self, retire: impl FnOnce() + Send + 'static) {
        let mut state = self.admission.lock().unwrap();
        if state.closure.is_some() && state.sending == 0 {
            drop(state);
            retire();
        } else {
            state.retire = Some(Box::new(retire));
        }
    }

    pub(super) fn reader(&self, task: Option<TaskId>) {
        self.admission.lock().unwrap().reader = task;
    }

    pub(super) fn cancelled(&self) -> impl Future<Output = ()> + use<'_> {
        self.cancel.cancelled()
    }

    pub(super) fn closure(&self) -> Option<QueueClosure> {
        self.admission.lock().unwrap().closure
    }

    pub(super) fn can_start(&self) -> bool {
        self.closure().is_none() && !self.cancel.is_cancelled()
    }

    fn begin_send(&self) -> Option<SendGuard<'_>> {
        let mut admission = self.admission.lock().unwrap();
        if admission.closure.is_some() || self.cancel.is_cancelled() {
            return None;
        }
        admission.sending += 1;
        Some(SendGuard(self))
    }

    // Only the consumer waits, and only sends that passed their final check
    // can still enqueue. Outstanding reservations do not hold cleanup open.
    pub(super) async fn wait_for_sends(&self) {
        while self.admission.lock().unwrap().sending > 0 {
            self.sends_finished.notified().await;
        }
    }
}

struct SendGuard<'a>(&'a QueueState);

impl Drop for SendGuard<'_> {
    fn drop(&mut self) {
        let (finished, retire) = {
            let mut admission = self.0.admission.lock().unwrap();
            admission.sending -= 1;
            let finished = admission.sending == 0 && admission.closure.is_some();
            let retire = if finished {
                admission.retire.take()
            } else {
                None
            };
            (finished, retire)
        };
        if let Some(retire) = retire {
            retire();
        }
        if finished {
            self.0.sends_finished.notify_one();
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum ConsumerTask {
    Handler { id: TaskId, serial: bool },
    Pull,
}

pub(super) struct QueueSender<M> {
    tx: mpsc::Sender<Queued<M>>,
    pub(super) state: Arc<QueueState>,
    consumer: ConsumerTask,
    address: String,
    closed: CancellationToken,
}

impl<M: Send + 'static> QueueSender<M> {
    pub(super) fn waits_for_self(&self, request: bool) -> bool {
        let Some(current) = crate::context::current_task_id() else {
            return false;
        };
        match self.consumer {
            ConsumerTask::Handler { id, serial } => current == id && (!request || serial),
            ConsumerTask::Pull => self.state.admission.lock().unwrap().reader == Some(current),
        }
    }

    pub(super) fn channel(
        address: &str,
        capacity: usize,
        consumer: ConsumerTask,
        closed: CancellationToken,
        cancel: CancellationToken,
        stats: Option<Arc<QueueStats>>,
    ) -> (Self, mpsc::Receiver<Queued<M>>) {
        let (tx, rx) = mpsc::channel(capacity);
        let sender = Self {
            tx,
            state: Arc::new(QueueState {
                cancel,
                admission: Mutex::default(),
                sends_finished: Notify::new(),
                stats,
            }),
            consumer,
            address: address.into(),
            closed,
        };
        (sender, rx)
    }

    pub(super) async fn reserve(self: Arc<Self>) -> Result<Reservation<M>> {
        let future = Box::pin(self.tx.clone().reserve_owned());
        let mut reservation = Reservation::new(
            self,
            ReservationState::Acquiring {
                future,
                waiting: false,
            },
        );
        poll_fn(|cx| reservation.poll_ready(cx)).await?;
        Ok(reservation)
    }

    pub(super) fn try_reserve(self: Arc<Self>) -> Result<Option<Reservation<M>>> {
        self.check_open()?;
        let permit = match self.tx.clone().try_reserve_owned() {
            Ok(permit) => permit,
            Err(TrySendError::Full(_)) => {
                self.check_open()?;
                if let Some(stats) = &self.state.stats {
                    stats.full();
                }
                return Ok(None);
            }
            Err(TrySendError::Closed(_)) => {
                return Err(if self.closed.is_cancelled() {
                    VertxError::VertxClosed
                } else {
                    self.closed_error()
                });
            }
        };
        let state = ReservationState::reserved(permit, self.state.stats.as_deref());
        Ok(Some(Reservation::new(self, state)))
    }

    fn check_open(&self) -> Result<()> {
        if self.closed.is_cancelled() {
            Err(VertxError::VertxClosed)
        } else if !self.state.can_start() || self.tx.is_closed() {
            Err(self.closed_error())
        } else {
            Ok(())
        }
    }

    fn closed_error(&self) -> VertxError {
        VertxError::ChannelClosed(self.address.clone())
    }
}

type Permit<M> = mpsc::OwnedPermit<Queued<M>>;
type AcquireResult<M> = std::result::Result<Permit<M>, mpsc::error::SendError<()>>;
type Acquire<M> = Pin<Box<dyn Future<Output = AcquireResult<M>> + Send>>;

enum ReservationState<M> {
    Acquiring { future: Acquire<M>, waiting: bool },
    Reserved(Permit<M>),
    Released,
}

impl<M> ReservationState<M> {
    fn reserved(permit: Permit<M>, stats: Option<&QueueStats>) -> Self {
        if let Some(stats) = stats {
            stats.reserved.fetch_add(1, Ordering::Relaxed);
        }
        Self::Reserved(permit)
    }
}

/// One queue position and, once ready, one slot. Drop releases both accounting
/// and Tokio's reservation even if a waiting sender is aborted before wakeup.
pub(super) struct Reservation<M: Send + 'static> {
    sender: Arc<QueueSender<M>>,
    cancel: Pin<Box<WaitForCancellationFutureOwned>>,
    state: ReservationState<M>,
}

impl<M: Send + 'static> Reservation<M> {
    fn new(sender: Arc<QueueSender<M>>, state: ReservationState<M>) -> Self {
        let cancel = sender.state.cancellation();
        Self {
            sender,
            cancel,
            state,
        }
    }

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        if let Err(error) = self.sender.check_open() {
            return Poll::Ready(Err(error));
        }
        if self.cancel.as_mut().poll(cx).is_ready() {
            return Poll::Ready(self.sender.check_open());
        }
        let (future, waiting) = match &mut self.state {
            ReservationState::Acquiring { future, waiting } => (future, waiting),
            ReservationState::Reserved(_) => return Poll::Ready(Ok(())),
            ReservationState::Released => return Poll::Ready(Err(self.sender.closed_error())),
        };
        match future.as_mut().poll(cx) {
            Poll::Pending => {
                if !std::mem::replace(waiting, true)
                    && let Some(stats) = &self.sender.state.stats
                {
                    stats.waiting.fetch_add(1, Ordering::Relaxed);
                    // Tokio can also yield for its cooperative budget.
                    if self.sender.tx.capacity() == 0 {
                        stats.full();
                    }
                }
                Poll::Pending
            }
            Poll::Ready(result) => Poll::Ready(self.finish_acquire(result)),
        }
    }

    fn finish_acquire(&mut self, result: AcquireResult<M>) -> Result<()> {
        drop(self.release());
        let permit = result.map_err(|_| self.sender.closed_error())?;
        self.state = ReservationState::reserved(permit, self.sender.state.stats.as_deref());
        self.sender.check_open()
    }

    fn release(&mut self) -> ReservationState<M> {
        let state = std::mem::replace(&mut self.state, ReservationState::Released);
        if let Some(stats) = &self.sender.state.stats {
            match &state {
                ReservationState::Acquiring { waiting: true, .. } => {
                    stats.waiting.fetch_sub(1, Ordering::Relaxed);
                }
                ReservationState::Reserved(_) => {
                    stats.reserved.fetch_sub(1, Ordering::Relaxed);
                }
                ReservationState::Acquiring { waiting: false, .. } | ReservationState::Released => {
                }
            }
        }
        state
    }

    pub(super) fn send(self, queued: Queued<M>) -> Result<()> {
        self.send_recover(queued).map_err(|(error, _)| error)
    }

    pub(super) fn send_recover(
        mut self,
        mut queued: Queued<M>,
    ) -> std::result::Result<(), (VertxError, M)> {
        // Tracing callbacks can reenter the bus before the final liveness check.
        let trace = queued.trace.mark_enqueued();
        if let Err(error) = self.sender.check_open() {
            return Err((error, queued.message));
        }
        let ReservationState::Reserved(permit) = self.release() else {
            unreachable!("only a ready reservation can be sent");
        };
        let Some(sending) = self.sender.state.begin_send() else {
            return Err((self.sender.closed_error(), queued.message));
        };
        if let Some(stats) = &self.sender.state.stats {
            // Update counts before waking a receiver which may immediately dequeue.
            stats.queued.fetch_add(1, Ordering::Relaxed);
        }
        permit.send(queued);
        drop(sending);
        if let Some(trace) = trace {
            trace.log_enqueued();
        }
        Ok(())
    }
}

impl<M: Send + 'static> Drop for Reservation<M> {
    fn drop(&mut self) {
        drop(self.release());
    }
}
