//! Single-reader mailboxes. Handlers own their inbox until the managed task
//! exits. Pull receivers can escape, so scope cleanup must be able to take it.
use super::envelope::Queued;
use super::queue::{QueueClosure, QueueState};
use super::route::{Registration, SubscriptionRegistration};
use crate::context::{Context, ExceptionHandler, current_task_id, retire_exception_handler};
use crate::scope::ResourceOwner;
use crate::task::{TraceScope, TracedFuture};
use crate::{Result, VertxError};
use std::future::{Future, poll_fn};
use std::mem::DropGuard;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use tokio::sync::mpsc;
use tokio_util::task::task_tracker::TaskTrackerToken;

type Inbox<M> = mpsc::Receiver<Queued<M>>;

// This token follows the inbox while it is being polled or retired by a
// concurrent sender. Publish completion only after dropping the queued values.
struct TrackedInbox<M> {
    rx: Inbox<M>,
    _tracked: TaskTrackerToken,
}

impl<M> TrackedInbox<M> {
    fn retire(self) {
        // A payload destructor must not unwind through the shutdown coordinator
        // or an unrelated producer that happened to commit the final send.
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(self.rx))) {
            let error = crate::error::panic_error(payload);
            crate::diagnostics::lifecycle_log(|| {
                tracing::error!(%error, "buffered message destructor panicked");
            });
        }
    }
}

struct Slot<M> {
    inbox: Option<TrackedInbox<M>>,
    closed: bool,
}

enum Mailbox<M> {
    Managed(Inbox<M>),
    Pull(Arc<Mutex<Slot<M>>>),
}

/// Single-consumer mailbox bound to its registering logical Context.
/// Register in start and move into a task on that Context. Drop unregisters it.
/// A retained handle cannot keep a stopped scope's buffered messages alive.
#[must_use = "dropping a receiver immediately unregisters the route"]
pub struct Receiver<M> {
    mailbox: Mailbox<M>,
    pub(super) registration: SubscriptionRegistration,
    pub(super) owner: ResourceOwner,
    pub(super) queue: Arc<QueueState>,
    pub(super) exception_handler: Option<ExceptionHandler>,
}

/// Captured sender dispatch and the receiving operation's span.
pub struct MessageContext(TraceScope);

impl MessageContext {
    /// Re-enters the sender's dispatch and processing span on each poll and drop.
    /// Execution and error handling stay with the caller.
    pub fn instrument<F: Future>(self, future: F) -> impl Future<Output = F::Output> {
        TracedFuture::new(future, self.0)
    }
}

impl<M: Send + 'static> Receiver<M> {
    pub(super) fn new(
        registration: Registration<M>,
        owner: ResourceOwner,
        tracked: Option<TaskTrackerToken>,
    ) -> Self {
        let mailbox = match tracked {
            None => Mailbox::Managed(registration.rx),
            Some(tracked) => {
                let slot = Arc::new(Mutex::new(Slot {
                    inbox: Some(TrackedInbox {
                        rx: registration.rx,
                        _tracked: tracked,
                    }),
                    closed: false,
                }));
                let cleanup = slot.clone();
                registration.state.on_close(move || {
                    let retired = {
                        let mut state = cleanup.lock().unwrap();
                        state.closed = true;
                        state.inbox.take()
                    };
                    if let Some(inbox) = retired {
                        inbox.retire();
                    }
                });
                Mailbox::Pull(slot)
            }
        };
        Self {
            mailbox,
            registration: registration.subscription,
            owner,
            queue: registration.state,
            exception_handler: None,
        }
    }
}

impl<M> Receiver<M> {
    /// Removes the route and discards buffered messages. Safe to repeat.
    pub fn close(&mut self) {
        self.registration.unregister();
        self.owner.forget_resource(self.registration.id);
    }

    /// Waits for one message. Cancelling a pending wait consumes nothing.
    /// Closed mailboxes return None. Polling outside the registering Context
    /// returns [`VertxError::ContextMismatch`] without touching the queue.
    pub async fn recv(&mut self) -> Result<Option<M>> {
        Ok(self.next_message().await?.map(|queued| queued.message))
    }

    /// Like [`Self::recv`], with explicit tracing for the caller's processing future.
    pub async fn recv_traced(&mut self) -> Result<Option<(M, MessageContext)>> {
        let Some(queued) = self.next_message().await? else {
            return Ok(None);
        };
        let ctx = Context::current().ok_or(VertxError::ContextMismatch)?;
        Ok(Some((
            queued.message,
            MessageContext(queued.trace.processing_scope(&ctx)),
        )))
    }

    async fn next_message(&mut self) -> Result<Option<Queued<M>>> {
        let Mailbox::Pull(slot) = &self.mailbox else {
            unreachable!("managed inbox is private")
        };
        let queue = &self.queue;
        let owner = self.owner.context_id;
        let cancelled = queue.cancelled();
        tokio::pin!(cancelled);
        let queued = poll_fn(|cx| {
            if !Context::with_current(|ctx| ctx.is_some_and(|c| c.id() == owner)) {
                return Poll::Ready(Err(VertxError::ContextMismatch));
            }
            if cancelled.as_mut().poll(cx).is_ready() || !queue.can_start() {
                return Poll::Ready(Ok(None));
            }
            // poll_recv may wake a producer that closes this very receiver.
            // Never poll, wake, or drop messages while holding the slot lock.
            let Some(inbox) = slot.lock().unwrap().inbox.take() else {
                return Poll::Ready(Ok(None));
            };
            let mut inbox = DropGuard::new(inbox, |inbox| {
                let mut state = slot.lock().unwrap();
                if state.closed {
                    drop(state);
                    inbox.retire();
                } else {
                    state.inbox = Some(inbox);
                }
            });
            queue.reader(current_task_id());
            let item = std::task::ready!(inbox.rx.poll_recv(cx));
            if !queue.can_start() {
                return Poll::Ready(Ok(None));
            }
            Poll::Ready(Ok(item))
        })
        .await?;
        Ok(self.dequeued(queued))
    }

    pub(super) fn cancellation_result(&self) -> Result<()> {
        match self.queue.closure() {
            Some(QueueClosure::Unregistered) => Ok(()),
            _ => Err(self.owner.terminated()),
        }
    }

    pub(super) async fn finish_receiving(self) {
        self.registration.unregister();
        self.queue.wait_for_sends().await;
        drop(self);
    }

    pub(super) async fn receive(&mut self) -> Option<Queued<M>> {
        let Mailbox::Managed(rx) = &mut self.mailbox else {
            unreachable!("handler owns its inbox")
        };
        let queued = rx.recv().await;
        self.dequeued(queued)
    }

    fn dequeued(&self, message: Option<Queued<M>>) -> Option<Queued<M>> {
        let item = message?;
        self.queue.dequeued();
        item.trace.dequeue();
        Some(item)
    }
}

impl<M> Drop for Receiver<M> {
    fn drop(&mut self) {
        self.close();
        retire_exception_handler(self.exception_handler.take());
    }
}
