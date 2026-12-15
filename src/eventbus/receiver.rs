//! Single-reader mailboxes. Handlers own their inbox until the managed task
//! exits. Pull receivers can escape, so scope cleanup must be able to take it.
use super::envelope::Extract;
use super::queue::{QueueClosure, QueueState};
use super::route::{Registration, SubscriptionRegistration};
use super::trace::{Incoming, empty_scope};
use crate::context::{Context, current_task_id};
use crate::scope::ResourceOwner;
use crate::task::{TraceScope, TracedFuture};
use crate::{Result, VertxError};
use futures::lock::Mutex;
use std::future::{Future, poll_fn};
use std::mem::DropGuard;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use tokio::sync::mpsc;
use tokio_util::task::task_tracker::TaskTrackerToken;

type Inbox<M> = mpsc::Receiver<M>;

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
                tracing::error!(
                    error_kind = error.kind(),
                    "buffered message destructor panicked"
                );
            });
        }
    }
}

// Only the receiver and the single close callback can touch this slot.
// Both use try_lock: a collision always means the other party is closing
// or has taken responsibility for putting back the inbox.
struct Slot<M> {
    inbox: Mutex<Option<Box<TrackedInbox<M>>>>,
    closed: AtomicBool,
}

impl<M> Slot<M> {
    fn take(&self) -> Option<Box<TrackedInbox<M>>> {
        self.inbox.try_lock()?.take()
    }

    fn close(&self) {
        self.closed.swap(true, Ordering::AcqRel);
        if let Some(inbox) = self.take() {
            inbox.retire();
        }
    }

    fn put(&self, inbox: Box<TrackedInbox<M>>) {
        {
            let Some(mut slot) = self.inbox.try_lock() else {
                return inbox.retire();
            };
            *slot = Some(inbox);
        }
        // Pair RMWs after releasing the slot: either close sees the returned
        // inbox or this thread observes the close that raced the return.
        if self.closed.fetch_or(false, Ordering::AcqRel)
            && let Some(retired) = self.take()
        {
            retired.retire();
        }
    }
}

enum Mailbox<M> {
    Managed(Inbox<M>),
    Pull(Arc<Slot<M>>),
}

/// Single-consumer mailbox bound to its registering logical Context.
/// Register in start and move into a task on that Context. Drop unregisters it.
/// A retained handle cannot keep a stopped scope's buffered messages alive.
#[must_use = "dropping a receiver immediately unregisters the route"]
pub struct Receiver<M> {
    mailbox: Mailbox<M>,
    extract: Extract<M>,
    pub(super) registration: SubscriptionRegistration,
    pub(super) owner: ResourceOwner,
    pub(super) queue: Arc<QueueState>,
}

/// Captured sender dispatch and the receiving operation's span.
pub struct MessageTraceContext(TraceScope);

impl MessageTraceContext {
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
        extract: Extract<M>,
    ) -> Self {
        let mailbox = match tracked {
            None => Mailbox::Managed(registration.rx),
            Some(tracked) => {
                let slot = Arc::new(Slot {
                    inbox: Mutex::new(Some(Box::new(TrackedInbox {
                        rx: registration.rx,
                        _tracked: tracked,
                    }))),
                    closed: AtomicBool::new(false),
                });
                let cleanup = slot.clone();
                registration.state.on_close(move || cleanup.close());
                Mailbox::Pull(slot)
            }
        };
        Self {
            mailbox,
            extract,
            registration: registration.subscription,
            owner,
            queue: registration.state,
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
    #[inline]
    pub async fn recv(&mut self) -> Result<Option<M>> {
        let Some(mut message) = self.next_message().await? else {
            return Ok(None);
        };
        if let Some(trace) = (self.extract)(&mut message) {
            trace.dequeue();
        }
        Ok(Some(message))
    }

    /// Converts this receiver into a stream with the same ownership and cancellation
    /// rules as [`Self::recv`]. Each read on the wrong Context yields one
    /// [`VertxError::ContextMismatch`]. Resume on the owner to keep receiving.
    /// Closing ends the stream. Dropping the stream unregisters the subscription.
    pub fn into_stream(self) -> impl futures::Stream<Item = Result<M>> {
        use futures::StreamExt;
        futures::stream::unfold(self, |mut receiver| async move {
            let item = receiver.recv().await.transpose()?;
            Some((item, receiver))
        })
        .fuse()
    }

    /// Like [`Self::recv`], with explicit tracing for the caller's processing future.
    pub async fn recv_traced(&mut self) -> Result<Option<(M, MessageTraceContext)>> {
        let Some(mut message) = self.next_message().await? else {
            return Ok(None);
        };
        let ctx = Context::current().ok_or(VertxError::ContextMismatch)?;
        let scope = (self.extract)(&mut message).map_or_else(empty_scope, |t| {
            t.dequeue();
            t.processing(&ctx).0.unwrap_or_else(empty_scope)
        });
        Ok(Some((message, MessageTraceContext(scope))))
    }

    #[inline]
    async fn next_message(&mut self) -> Result<Option<M>> {
        let Mailbox::Pull(slot) = &self.mailbox else {
            unreachable!("managed inbox is private")
        };
        let queue = &self.queue;
        let owner = self.owner.context_id;
        let mut cancelled = std::pin::pin!(None);
        poll_fn(|cx| {
            if !Context::with_current(|ctx| ctx.is_some_and(|c| c.id() == owner)) {
                return Poll::Ready(Err(VertxError::ContextMismatch));
            }
            if !queue.can_start() {
                return Poll::Ready(Ok(None));
            }
            // poll_recv may wake a producer that closes this very receiver.
            // Never poll, wake, or drop messages while holding the slot lock.
            let Some(inbox) = slot.take() else {
                return Poll::Ready(Ok(None));
            };
            let mut inbox = DropGuard::new(inbox, |inbox| slot.put(inbox));
            queue.reader(current_task_id());
            let item = inbox.rx.poll_recv(cx);
            drop(inbox);
            match item {
                Poll::Ready(Some(message)) if queue.can_start() => {
                    queue.dequeued();
                    Poll::Ready(Ok(Some(message)))
                }
                Poll::Ready(_) => Poll::Ready(Ok(None)),
                Poll::Pending => {
                    if cancelled.is_none() {
                        cancelled.as_mut().set(Some(queue.cancelled()));
                    }
                    cancelled
                        .as_mut()
                        .as_pin_mut()
                        .expect("pending receive installed its cancellation future")
                        .poll(cx)
                        .map(|()| Ok(None))
                }
            }
        })
        .await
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

    #[inline]
    pub(super) fn poll_receive(
        &mut self,
        cx: &mut std::task::Context<'_>,
        cancellation: std::pin::Pin<&mut impl Future<Output = ()>>,
    ) -> Poll<Option<(M, Option<Incoming>)>> {
        let Mailbox::Managed(rx) = &mut self.mailbox else {
            unreachable!("handler owns its inbox")
        };
        let mut message = match rx.poll_recv(cx) {
            Poll::Ready(Some(message)) => message,
            Poll::Ready(None) => return Poll::Ready(None),
            Poll::Pending => return cancellation.poll(cx).map(|()| None),
        };
        self.queue.dequeued();
        let trace = (self.extract)(&mut message);
        if let Some(t) = &trace {
            t.dequeue();
        }
        Poll::Ready(Some((message, trace)))
    }
}

impl<M> Drop for Receiver<M> {
    fn drop(&mut self) {
        self.close();
    }
}
