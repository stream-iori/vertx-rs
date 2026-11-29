use super::envelope::ErasedEnvelope;
use super::queue::QueueState;
use super::route::{Registration, SubscriptionRegistration};
use crate::context::{Context, ExceptionHandler, retire_exception_handler};
use crate::scope::ResourceOwner;
use crate::{Envelope, MessageProcessing, Result, TaskHandle, VertxError};
use futures::stream::FusedStream;
use futures::{Stream, StreamExt};
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use tokio::sync::mpsc;

pub(super) struct ConsumerState {
    rx: mpsc::Receiver<ErasedEnvelope>,
    registration: SubscriptionRegistration,
    owner: Option<ResourceOwner>,
    queue: Arc<QueueState>,
    cancellation: Pin<Box<tokio_util::sync::WaitForCancellationFutureOwned>>,
    exception_handler: Option<ExceptionHandler>,
    terminal: bool,
}

impl ConsumerState {
    pub(super) fn new(registration: Registration, owner: Option<ResourceOwner>) -> Self {
        let Registration {
            rx,
            subscription,
            state: queue,
        } = registration;
        Self {
            rx,
            registration: subscription,
            owner,
            cancellation: queue.cancellation(),
            exception_handler: None,
            terminal: false,
            queue,
        }
    }

    pub(super) fn address(&self) -> &str {
        self.registration.address()
    }

    pub(super) fn handler_context(&self) -> Result<Context> {
        let owner = self.owner.as_ref().ok_or(VertxError::ContextMismatch)?;
        Context::current()
            .filter(|context| context.id() == owner.context_id)
            .ok_or(VertxError::ContextMismatch)
    }

    pub(super) fn set_exception_handler(
        &mut self,
        handler: impl Fn(&VertxError) + Send + Sync + 'static,
    ) {
        let retired = self.exception_handler.replace(Arc::new(handler));
        retire_exception_handler(retired);
    }

    pub(super) fn clear_exception_handler(&mut self) {
        retire_exception_handler(self.exception_handler.take());
    }

    fn unregister(&self) {
        self.registration.unregister();
        if let Some(owner) = &self.owner {
            owner.forget_resource(self.registration.id);
        }
    }

    fn terminate(&mut self) {
        self.terminal = true;
        self.rx.close();
        self.unregister();
    }

    pub(super) fn is_terminated(&self) -> bool {
        self.terminal
    }

    pub(super) fn poll_next_with<T>(
        &mut self,
        cx: &mut TaskContext<'_>,
        decode: impl FnOnce(ErasedEnvelope, &str, Option<ExceptionHandler>) -> Result<T>,
    ) -> Poll<Option<Result<T>>> {
        if self.terminal {
            return Poll::Ready(None);
        }
        if self.cancellation.as_mut().poll(cx).is_ready() {
            let error = self
                .owner
                .as_ref()
                .map(ResourceOwner::terminated)
                .unwrap_or(VertxError::VertxClosed);
            self.terminate();
            return Poll::Ready(Some(Err(error)));
        }
        match self.rx.poll_recv(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => {
                self.terminate();
                Poll::Ready(None)
            }
            Poll::Ready(Some(envelope)) => {
                self.queue.dequeued();
                envelope.trace.dequeue();
                let result = decode(envelope, self.address(), self.exception_handler.clone());
                if result.is_err() {
                    self.terminate();
                }
                Poll::Ready(Some(result))
            }
        }
    }
}

impl Drop for ConsumerState {
    fn drop(&mut self) {
        self.unregister();
        self.clear_exception_handler();
    }
}

pub(super) fn spawn_handler<M, Fut>(
    context: Context,
    mut inbox: impl Stream<Item = Result<M>> + Unpin + Send + 'static,
    processing: fn(&M) -> MessageProcessing,
    mut callback: impl FnMut(M) -> Fut + Send + 'static,
) -> Result<TaskHandle<()>>
where
    M: Send + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    context.spawn(async move {
        while let Some(message) = inbox.next().await.transpose()? {
            let processing = processing(&message);
            // Invoke the callback inside the message's tracing and panic boundary.
            processing.run(async { callback(message).await }).await?;
        }
        Ok(())
    })
}

/// A subscription for one-way messages. Drop unregisters; scope cancellation
/// stops receiving even when messages remain buffered.
/// Keeping a consumer does not keep the owning executors alive.
pub struct Consumer<T> {
    state: ConsumerState,
    _marker: PhantomData<T>,
}

impl<T: Send + 'static> Consumer<T> {
    pub(super) fn new(state: ConsumerState) -> Self {
        Self {
            state,
            _marker: PhantomData,
        }
    }

    /// Starts a managed task that awaits the callback for each message before
    /// receiving the next one. Call this in the Context that registered the
    /// subscription, such as in `start`, or get [`VertxError::ContextMismatch`].
    /// A failed start drops the subscription.
    ///
    /// [`MessageProcessing::run`] supplies per-message tracing and error
    /// reporting. The returned handle can abort the task and wait for cleanup.
    /// Dropping the handle leaves the task running under its owning scope.
    pub fn handler<Fut>(
        self,
        callback: impl FnMut(Envelope<T>) -> Fut + Send + 'static,
    ) -> Result<TaskHandle<()>>
    where
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        spawn_handler(
            self.state.handler_context()?,
            self,
            Envelope::processing,
            callback,
        )
    }

    /// Pulls one message. `None` marks the end of the stream. Cancellation and
    /// conversion failures are returned once, followed by `None`.
    ///
    /// Register the consumer in `start` and move it into a managed task to keep
    /// the receive loop alive after deployment readiness.
    ///
    /// ```
    /// use std::rc::Rc;
    /// use vertx_rs::{MessageAddress, Result, Verticle, Vertx};
    ///
    /// const DELTA: MessageAddress<u64> = MessageAddress::new("counter.delta");
    /// struct Service;
    /// impl Verticle for Service {
    ///     async fn start(&mut self, vertx: &Vertx) -> Result<()> {
    ///         let mut inbox = vertx.event_bus().consumer(&DELTA)?;
    ///         let label = Rc::new(String::from("count"));
    ///         vertx.spawn_local(async move {
    ///             let mut count = 0u64;
    ///             while let Some(message) = inbox.recv().await? {
    ///                 tokio::task::yield_now().await;
    ///                 count += message.into_body();
    ///                 println!("{label}: {count}");
    ///             }
    ///             Ok(())
    ///         })?;
    ///         Ok(())
    ///     }
    /// }
    /// ```
    pub async fn recv(&mut self) -> Result<Option<Envelope<T>>> {
        self.next().await.transpose()
    }
    /// Returns the address this consumer was registered for.
    pub fn address(&self) -> &str {
        self.state.address()
    }

    /// Sets the hook used when processing messages received after this call.
    /// The hook is used by [`Self::handler`] and [`MessageProcessing::run`].
    pub fn set_exception_handler(&mut self, handler: impl Fn(&VertxError) + Send + Sync + 'static) {
        self.state.set_exception_handler(handler);
    }

    /// Restores the deployment and instance fallback for later messages.
    pub fn clear_exception_handler(&mut self) {
        self.state.clear_exception_handler();
    }
}

// T is only a type marker; no pinned T lives in this struct. The cancellation
// future remains pinned in its Box even when the Consumer moves.
impl<T> Unpin for Consumer<T> {}

impl<T: Send + 'static> Stream for Consumer<T> {
    type Item = Result<Envelope<T>>;
    fn poll_next(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut()
            .state
            .poll_next_with(cx, ErasedEnvelope::into_message)
    }
}

impl<T: Send + 'static> FusedStream for Consumer<T> {
    fn is_terminated(&self) -> bool {
        self.state.is_terminated()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MessageAddress;

    #[tokio::test]
    async fn stream_drains_buffer_before_eof_and_only_unregisters_its_consumer() {
        let vx = crate::Vertx::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .build()
            .unwrap();
        const EOF: MessageAddress<u32> = MessageAddress::new("eof");
        let bus = vx.event_bus();
        let mut consumer = bus.consumer(&EOF).unwrap();
        bus.send(&EOF, 1).await.unwrap();
        bus.send(&EOF, 2).await.unwrap();
        let mut other = bus.consumer(&EOF).unwrap();
        consumer.state.rx.close();
        assert_eq!(consumer.next().await.unwrap().unwrap().into_body(), 1);
        assert_eq!(consumer.next().await.unwrap().unwrap().into_body(), 2);
        assert!(consumer.next().await.is_none());
        assert!(consumer.next().await.is_none());
        assert!(consumer.is_terminated());
        bus.send(&EOF, 3).await.unwrap();
        assert_eq!(other.recv().await.unwrap().unwrap().into_body(), 3);
        vx.close().await.unwrap();
    }
}
