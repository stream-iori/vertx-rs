use super::envelope::ErasedEnvelope;
use super::queue::QueueState;
use super::route::{Registration, SubscriptionRegistration};
use crate::context::{ExceptionHandler, retire_exception_handler};
use crate::scope::ResourceOwner;
use crate::{Envelope, Result, VertxError};
use futures::stream::FusedStream;
use futures::{Stream, StreamExt};
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use tokio::sync::mpsc;

/// A pull consumer. Drop unregisters; scope cancellation stops receiving even
/// when messages remain buffered.
/// Keeping a consumer does not keep the owning executors alive.
pub struct Consumer<T> {
    rx: mpsc::Receiver<ErasedEnvelope>,
    registration: SubscriptionRegistration,
    owner: Option<ResourceOwner>,
    queue: Arc<QueueState>,
    cancellation: Pin<Box<tokio_util::sync::WaitForCancellationFutureOwned>>,
    exception_handler: Option<ExceptionHandler>,
    terminal: bool,
    _marker: PhantomData<T>,
}
impl<T: Send + 'static> Consumer<T> {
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
            _marker: PhantomData,
        }
    }
    /// Pulls one message. `None` marks the end of the stream. Cancellation and
    /// conversion failures are returned once, followed by `None`.
    ///
    /// Register the consumer in `start` and move it into a managed task to keep
    /// the receive loop alive after deployment readiness.
    ///
    /// ```
    /// use std::rc::Rc;
    /// use vertx_rs::{Result, Verticle, Vertx, VertxError};
    ///
    /// struct Service;
    /// impl Verticle for Service {
    ///     async fn start(&mut self, vertx: &Vertx) -> Result<()> {
    ///         let mut inbox = vertx.event_bus().consumer::<()>("count")?;
    ///         let label = Rc::new(String::from("count"));
    ///         vertx.spawn_local(async move {
    ///             let mut count = 0u64;
    ///             while let Some(message) = inbox.recv().await? {
    ///                 tokio::task::yield_now().await;
    ///                 count += 1;
    ///                 match message.reply(format!("{label}: {count}")) {
    ///                     Ok(()) | Err(VertxError::ReplyClosed) => {}
    ///                     Err(error) => return Err(error),
    ///                 }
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
        self.registration.address()
    }

    /// Sets the hook used when processing messages received after this call.
    /// The hook is used by [`crate::MessageProcessing::run`].
    pub fn set_exception_handler(&mut self, handler: impl Fn(&VertxError) + Send + Sync + 'static) {
        let retired = self.exception_handler.replace(Arc::new(handler));
        retire_exception_handler(retired);
    }

    /// Restores the deployment and instance fallback for later messages.
    pub fn clear_exception_handler(&mut self) {
        retire_exception_handler(self.exception_handler.take());
    }
}

// T is only a type marker; no pinned T lives in this struct. The cancellation
// future remains pinned in its Box even when the Consumer moves.
impl<T> Unpin for Consumer<T> {}
impl<T> Consumer<T> {
    fn unregister(&self) {
        self.registration.unregister();
        if let Some(owner) = &self.owner {
            owner.forget_resource(self.registration.id);
        }
    }
    pub(super) fn terminate(&mut self) {
        self.terminal = true;
        self.rx.close();
        self.unregister();
    }
}
impl<T: Send + 'static> Stream for Consumer<T> {
    type Item = Result<Envelope<T>>;
    fn poll_next(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.terminal {
            return Poll::Ready(None);
        }
        if this.cancellation.as_mut().poll(cx).is_ready() {
            let error = this
                .owner
                .as_ref()
                .map(ResourceOwner::terminated)
                .unwrap_or(VertxError::VertxClosed);
            this.terminate();
            return Poll::Ready(Some(Err(error)));
        }
        match this.rx.poll_recv(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => {
                this.terminate();
                Poll::Ready(None)
            }
            Poll::Ready(Some(envelope)) => {
                this.queue.dequeued();
                envelope.trace.dequeue();
                let result =
                    envelope.typed(this.registration.address(), this.exception_handler.clone());
                if result.is_err() {
                    this.terminate();
                }
                Poll::Ready(Some(result))
            }
        }
    }
}
impl<T: Send + 'static> FusedStream for Consumer<T> {
    fn is_terminated(&self) -> bool {
        self.terminal
    }
}
impl<T> Drop for Consumer<T> {
    fn drop(&mut self) {
        self.unregister();
        retire_exception_handler(self.exception_handler.take());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[rstest::rstest]
    #[case::empty(0)]
    #[case::buffered(2)]
    #[tokio::test]
    async fn stream_eof_is_fused_and_does_not_unregister_other_consumers(#[case] buffered: usize) {
        let vx = crate::Vertx::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .build()
            .unwrap();
        let mut consumer = vx.event_bus().consumer::<()>("eof").unwrap();
        for _ in 0..buffered {
            vx.event_bus().send("eof", ()).await.unwrap();
        }
        let mut other = vx.event_bus().consumer::<()>("eof").unwrap();
        consumer.rx.close();
        for _ in 0..buffered {
            assert!(consumer.next().await.unwrap().is_ok());
        }
        assert!(consumer.next().await.is_none());
        assert!(consumer.next().await.is_none());
        assert!(consumer.is_terminated());
        vx.event_bus().send("eof", ()).await.unwrap();
        assert!(other.recv().await.unwrap().is_some());
        vx.close().await.unwrap();
    }
}
