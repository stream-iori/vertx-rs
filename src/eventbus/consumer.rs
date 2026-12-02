use super::envelope::{ErasedEnvelope, MessageTrace};
use super::message_processing::ProcessingFuture;
use super::queue::{QueueClosure, QueueState};
use super::route::{Registration, RouteKind, SubscriptionRegistration};
use super::{ConsumerOptions, Envelope, EventBus};
use crate::context::{Context, ExceptionHandler, current_task_id, retire_exception_handler};
use crate::scope::ResourceOwner;
use crate::task::wait_with_context_check;
use crate::{Result, TaskHandle, TaskId, VertxError};
use futures::{FutureExt, StreamExt, future::Shared, stream::FuturesUnordered};
use std::future::{Future, ready};
use std::marker::PhantomData;
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

/// A running EventBus subscription with shared cleanup results.
/// Dropping the handle leaves the subscription managed by its scope.
#[derive(Clone)]
pub struct Subscription {
    registration: SubscriptionRegistration,
    owner: ResourceOwner,
    task_id: TaskId,
    done: Shared<TaskHandle<()>>,
}

impl Subscription {
    /// Removes the route immediately and waits for cleanup. Buffered messages
    /// are discarded and callbacks that already started can finish.
    /// Dropping the returned future leaves cleanup running.
    pub fn unregister(&self) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        let closure = if self
            .owner
            .scope()
            .and_then(|scope| scope.ensure_open())
            .is_ok()
        {
            QueueClosure::Unregistered
        } else {
            QueueClosure::Closed
        };
        self.registration.remove(closure);
        self.closed()
    }

    /// Waits for the consumer task's cleanup and returns its recorded outcome.
    /// Returns [`VertxError::WouldDeadlock`] from this subscription's own task.
    pub fn closed(&self) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        let id = self.task_id;
        let done = self.done.clone();
        wait_with_context_check(
            move || {
                if current_task_id() == Some(id) {
                    Err(VertxError::WouldDeadlock)
                } else {
                    Ok(())
                }
            },
            done,
        )
    }
}

pub(super) struct ConsumerState {
    rx: mpsc::Receiver<ErasedEnvelope>,
    registration: SubscriptionRegistration,
    owner: ResourceOwner,
    queue: Arc<QueueState>,
    exception_handler: Option<ExceptionHandler>,
}

impl ConsumerState {
    pub(super) fn new(registration: Registration, owner: ResourceOwner) -> Self {
        Self {
            rx: registration.rx,
            registration: registration.subscription,
            owner,
            queue: registration.state,
            exception_handler: None,
        }
    }

    async fn receive(&mut self) -> Option<ErasedEnvelope> {
        let envelope = self.rx.recv().await?;
        self.queue.dequeued();
        envelope.trace.dequeue();
        Some(envelope)
    }
}

impl Drop for ConsumerState {
    fn drop(&mut self) {
        self.registration.unregister();
        self.owner.forget_resource(self.registration.id);
        retire_exception_handler(self.exception_handler.take());
    }
}

type Decode<M> = fn(ErasedEnvelope, &str) -> Result<(M, MessageTrace)>;

pub(super) struct ConsumerConfig {
    bus: EventBus,
    address: String,
    options: ConsumerOptions,
    exception_handler: Option<ExceptionHandler>,
}

impl ConsumerConfig {
    pub(super) fn new(bus: &EventBus, address: &str, options: ConsumerOptions) -> Result<Self> {
        options.validate()?;
        bus.ensure_open()?;
        Ok(Self {
            bus: bus.clone(),
            address: address.into(),
            options,
            exception_handler: None,
        })
    }

    pub(super) fn address(&self) -> &str {
        &self.address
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

    pub(super) fn processor<M, F>(
        self,
        kind: RouteKind,
        decode: Decode<M>,
        callback: impl FnMut(M) -> F + Send + 'static,
    ) -> Result<Subscription>
    where
        F: Future<Output = Result<()>> + Send + 'static,
        M: 'static,
    {
        let context = self.bus.handler_context()?;
        let (ready, inbox) = oneshot::channel();
        let task = context.spawn(run_handler(
            inbox,
            self.options.concurrency(),
            decode,
            callback,
        ))?;
        self.activate(&context, kind, ready, task)
    }

    pub(super) fn processor_local<M, F>(
        self,
        kind: RouteKind,
        decode: Decode<M>,
        callback: impl FnMut(M) -> F + 'static,
    ) -> Result<Subscription>
    where
        F: Future<Output = Result<()>> + 'static,
        M: 'static,
    {
        let context = self.bus.handler_context()?;
        let (ready, inbox) = oneshot::channel();
        let task = context.spawn_local(run_handler(
            inbox,
            self.options.concurrency(),
            decode,
            callback,
        ))?;
        self.activate(&context, kind, ready, task)
    }

    fn activate(
        mut self,
        context: &Context,
        kind: RouteKind,
        ready: oneshot::Sender<ConsumerState>,
        task: TaskHandle<()>,
    ) -> Result<Subscription> {
        // Publish only after task admission. On a registration error, closing
        // the handoff lets the task exit without a subscription or a second error.
        let mut inbox =
            self.bus
                .register_consumer(context, &self.address, kind, self.options.capacity())?;
        inbox.exception_handler = self.exception_handler.take();
        let subscription = Subscription {
            registration: inbox.registration.clone(),
            owner: inbox.owner.clone(),
            task_id: task.id(),
            done: task.shared(),
        };
        ready
            .send(inbox)
            .map_err(|_| context.scope().terminated())?;
        Ok(subscription)
    }
}

impl Drop for ConsumerConfig {
    fn drop(&mut self) {
        self.clear_exception_handler();
    }
}

async fn run_handler<M, F>(
    inbox: oneshot::Receiver<ConsumerState>,
    concurrency: usize,
    decode: Decode<M>,
    mut callback: impl FnMut(M) -> F,
) -> Result<()>
where
    F: Future<Output = Result<()>>,
{
    let mut in_flight = FuturesUnordered::new();
    let Ok(mut inbox) = inbox.await else {
        return Ok(());
    };
    let mut cancellation = inbox.queue.cancellation();
    let outcome = loop {
        tokio::select! {
            biased;
            () = &mut cancellation => break match inbox.queue.closure() {
                Some(QueueClosure::Unregistered) => Ok(()),
                _ => Err(inbox.owner.terminated()),
            },
            Some(result) = in_flight.next() => result?,
            envelope = inbox.receive(), if in_flight.len() < concurrency => {
                let Some(envelope) = envelope else {
                    break Ok(());
                };
                let (message, trace) = decode(envelope, inbox.registration.address())?;
                match ProcessingFuture::start(trace, inbox.exception_handler.as_ref(), || {
                    inbox.queue.can_start().then(|| callback(message))
                }) {
                    Ok(Some(operation)) => in_flight.push(operation.run()),
                    Ok(None) => {}
                    Err(error) => break Err(error),
                }
            }
        }
    };
    // Release buffered messages as soon as reception stops. The scope's
    // existing grace period still applies to the callbacks already started.
    inbox.registration.unregister();
    inbox.queue.wait_for_sends().await;
    drop(inbox);
    while let Some(result) = in_flight.next().await {
        if outcome.is_ok() {
            result?;
        }
    }
    outcome
}

/// Configuration for a subscription to one-way messages.
///
/// Register the route with [`Self::handler`] or [`Self::processor`], or use
/// their local variants on the owning EventLoop.
pub struct Consumer<T> {
    config: ConsumerConfig,
    _marker: PhantomData<fn(T) -> T>,
}

impl<T: Send + 'static> Consumer<T> {
    pub(super) fn new(config: ConsumerConfig) -> Self {
        Self {
            config,
            _marker: PhantomData,
        }
    }

    /// Registers a synchronous callback in the current managed Context.
    /// The callback returns the result of handling one message directly.
    /// Keep it short on an EventLoop. Use [`Self::processor`] to await work.
    pub fn handler(
        self,
        mut callback: impl FnMut(Envelope<T>) -> Result<()> + Send + 'static,
    ) -> Result<Subscription> {
        self.processor(move |message| ready(callback(message)))
    }

    /// Registers a synchronous callback that may hold non-Send state.
    /// Call it on the current EventLoop of this instance.
    pub fn handler_local(
        self,
        mut callback: impl FnMut(Envelope<T>) -> Result<()> + 'static,
    ) -> Result<Subscription> {
        self.processor_local(move |message| ready(callback(message)))
    }

    /// Registers a managed callback that returns a Future for each message.
    /// Call it in the current Context of this instance, such as in `start`
    /// or a task started with [`crate::Vertx::spawn`]. Returns
    /// [`VertxError::ContextMismatch`] without a matching Context.
    ///
    /// The framework traces each callback and reports individual errors before
    /// continuing with later messages. Use [`Subscription::unregister`] to
    /// stop receiving messages and wait for cleanup.
    pub fn processor<F>(
        self,
        callback: impl FnMut(Envelope<T>) -> F + Send + 'static,
    ) -> Result<Subscription>
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        self.config.processor(
            RouteKind::message::<T>(),
            ErasedEnvelope::into_message,
            callback,
        )
    }

    /// Registers a processor with a potentially non-Send callback and
    /// Future on the current EventLoop of this instance.
    pub fn processor_local<F>(
        self,
        callback: impl FnMut(Envelope<T>) -> F + 'static,
    ) -> Result<Subscription>
    where
        F: Future<Output = Result<()>> + 'static,
    {
        self.config.processor_local(
            RouteKind::message::<T>(),
            ErasedEnvelope::into_message,
            callback,
        )
    }

    /// Returns the configured address.
    pub fn address(&self) -> &str {
        self.config.address()
    }

    /// Sets the hook used to report individual message failures after startup.
    pub fn set_exception_handler(&mut self, handler: impl Fn(&VertxError) + Send + Sync + 'static) {
        self.config.set_exception_handler(handler);
    }

    /// Restores the deployment and instance fallback before startup.
    pub fn clear_exception_handler(&mut self) {
        self.config.clear_exception_handler();
    }
}
