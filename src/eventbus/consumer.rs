use super::envelope::{ErasedEnvelope, MessageTrace};
use super::message_processing::ProcessingFuture;
use super::queue::QueueState;
use super::route::{Registration, RouteKind, SubscriptionRegistration};
use super::{ConsumerOptions, Envelope, EventBus};
use crate::context::{Context, ExceptionHandler, retire_exception_handler};
use crate::scope::ResourceOwner;
use crate::{Result, TaskHandle, VertxError};
use futures::{StreamExt, stream::FuturesUnordered};
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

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

    pub(super) fn handler<M, F>(
        self,
        kind: RouteKind,
        decode: Decode<M>,
        callback: impl FnMut(M) -> F + Send + 'static,
    ) -> Result<TaskHandle<()>>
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
        self.activate(&context, kind, ready)?;
        Ok(task)
    }

    pub(super) fn handler_local<M, F>(
        self,
        kind: RouteKind,
        decode: Decode<M>,
        callback: impl FnMut(M) -> F + 'static,
    ) -> Result<TaskHandle<()>>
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
        self.activate(&context, kind, ready)?;
        Ok(task)
    }

    fn activate(
        mut self,
        context: &Context,
        kind: RouteKind,
        ready: oneshot::Sender<ConsumerState>,
    ) -> Result<()> {
        // Publish only after task admission. On a registration error, closing
        // the handoff lets the task exit without a subscription or a second error.
        let mut inbox =
            self.bus
                .register_consumer(context, &self.address, kind, self.options.capacity())?;
        inbox.exception_handler = self.exception_handler.take();
        ready.send(inbox).map_err(|_| context.scope().terminated())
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
            () = &mut cancellation => break Err(inbox.owner.terminated()),
            Some(result) = in_flight.next() => result?,
            envelope = inbox.receive(), if in_flight.len() < concurrency => {
                let Some(envelope) = envelope else {
                    break Ok(());
                };
                let (message, trace) = decode(envelope, inbox.registration.address())?;
                match ProcessingFuture::start(trace, inbox.exception_handler.as_ref(), || callback(message)) {
                    Ok(Some(operation)) => in_flight.push(operation.run()),
                    Ok(None) => {}
                    Err(error) => break Err(error),
                }
            }
        }
    };
    // Release buffered messages as soon as reception stops. The scope's
    // existing grace period still applies to the callbacks already started.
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
/// Start it with [`Self::handler`] or [`Self::handler_local`] to register the route.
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

    /// Registers and starts a managed handler in the current Context of this
    /// instance, such as in `start` or a task started with `run_on_context`.
    /// Returns [`VertxError::ContextMismatch`] without a matching Context.
    ///
    /// The framework traces each callback and reports individual errors before
    /// continuing with later messages. Dropping the returned handle detaches
    /// the waiter. Abort and await it to cancel processing and unregister.
    pub fn handler<F>(
        self,
        callback: impl FnMut(Envelope<T>) -> F + Send + 'static,
    ) -> Result<TaskHandle<()>>
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        self.config.handler(
            RouteKind::message::<T>(),
            ErasedEnvelope::into_message,
            callback,
        )
    }

    /// Registers and starts a handler with a potentially non-Send callback and
    /// Future on the current EventLoop of this instance.
    pub fn handler_local<F>(
        self,
        callback: impl FnMut(Envelope<T>) -> F + 'static,
    ) -> Result<TaskHandle<()>>
    where
        F: Future<Output = Result<()>> + 'static,
    {
        self.config.handler_local(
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
