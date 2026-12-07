use super::envelope::Queued;
use super::message_processing::ProcessingFuture;
use super::queue::{QueueClosure, QueueState};
use super::route::{Registration, SubscriptionRegistration};
use super::{ConsumerOptions, EventBus};
use crate::context::{Context, ExceptionHandler, current_task_id, retire_exception_handler};
use crate::scope::ResourceOwner;
use crate::task::wait_with_context_check;
use crate::{Result, TaskHandle, TaskId, VertxError};
use futures::{FutureExt, StreamExt, future::Shared, stream::FuturesUnordered};
use std::any::TypeId;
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

pub(super) struct ConsumerState<M> {
    rx: mpsc::Receiver<Queued<M>>,
    registration: SubscriptionRegistration,
    owner: ResourceOwner,
    queue: Arc<QueueState>,
    exception_handler: Option<ExceptionHandler>,
}

impl<M> ConsumerState<M> {
    pub(super) fn new(registration: Registration<M>, owner: ResourceOwner) -> Self {
        Self {
            rx: registration.rx,
            registration: registration.subscription,
            owner,
            queue: registration.state,
            exception_handler: None,
        }
    }

    fn cancellation_result(&self) -> Result<()> {
        match self.queue.closure() {
            Some(QueueClosure::Unregistered) => Ok(()),
            _ => Err(self.owner.terminated()),
        }
    }

    async fn finish_receiving(self) {
        self.registration.unregister();
        self.queue.wait_for_sends().await;
        // Discard buffered messages before draining active processors.
        drop(self);
    }

    async fn receive(&mut self) -> Option<Queued<M>> {
        let envelope = self.rx.recv().await?;
        self.queue.dequeued();
        envelope.trace.dequeue();
        Some(envelope)
    }
}

impl<M> Drop for ConsumerState<M> {
    fn drop(&mut self) {
        self.registration.unregister();
        self.owner.forget_resource(self.registration.id);
        retire_exception_handler(self.exception_handler.take());
    }
}

/// Asynchronous processing of one delivered message.
///
/// Functions and closures returning a Future implement this trait automatically.
pub trait Processor<M> {
    /// Future whose completion marks the end of processing.
    type Future: Future<Output = Result<()>>;

    /// Starts processing a message on the subscription's Context.
    fn process(&mut self, message: M) -> Self::Future;
}

impl<M, F, Fut> Processor<M> for F
where
    F: FnMut(M) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    type Future = Fut;

    fn process(&mut self, message: M) -> Fut {
        self(message)
    }
}

/// Configuration for a subscription that receives messages of type `M`.
///
/// Register the route with `handler` or `handler_local`.
pub struct Consumer<M> {
    bus: EventBus,
    address: String,
    protocol: TypeId,
    options: ConsumerOptions,
    exception_handler: Option<ExceptionHandler>,
    message_type: PhantomData<fn(M) -> M>,
}

impl<M: Send + 'static> Consumer<M> {
    pub(super) fn new(
        bus: &EventBus,
        address: &str,
        protocol: TypeId,
        options: ConsumerOptions,
    ) -> Result<Self> {
        options.validate()?;
        bus.ensure_open()?;
        Ok(Self {
            bus: bus.clone(),
            address: address.into(),
            protocol,
            options,
            exception_handler: None,
            message_type: PhantomData,
        })
    }

    /// Returns the configured address.
    pub fn address(&self) -> &str {
        &self.address
    }

    /// Sets the hook used to report individual message failures after startup.
    pub fn set_exception_handler(&mut self, handler: impl Fn(&VertxError) + Send + Sync + 'static) {
        let retired = self.exception_handler.replace(Arc::new(handler));
        retire_exception_handler(retired);
    }

    /// Restores the deployment and instance fallback before startup.
    pub fn clear_exception_handler(&mut self) {
        retire_exception_handler(self.exception_handler.take());
    }

    /// Registers a synchronous callback on the current managed Context.
    ///
    /// ```compile_fail
    /// use vertx_rs::{EventBus, MessageAddress, Result};
    /// const NEWS: MessageAddress<u32> = MessageAddress::new("news");
    /// fn register(bus: &EventBus) -> Result<()> {
    ///     bus.consumer(&NEWS)?.handler(|_| async { Ok(()) })?;
    ///     Ok(())
    /// }
    /// ```
    pub fn handler(
        self,
        mut handler: impl FnMut(M) -> Result<()> + Send + 'static,
    ) -> Result<Subscription> {
        self.register(1, move |message| ready(handler(message)))
    }

    /// Registers a synchronous callback on the current EventLoop.
    pub fn handler_local(
        self,
        mut handler: impl FnMut(M) -> Result<()> + 'static,
    ) -> Result<Subscription> {
        self.register_local(1, move |message| ready(handler(message)))
    }

    /// Registers an asynchronous processor on the current managed Context.
    ///
    /// Messages start in mailbox order. Up to the configured number of
    /// processing Futures can overlap on the subscription's Context.
    ///
    /// ```compile_fail
    /// use vertx_rs::{Envelope, EventBus, MessageAddress, Result};
    /// const NEWS: MessageAddress<u32> = MessageAddress::new("news");
    /// fn register(bus: &EventBus) -> Result<()> {
    ///     bus.consumer(&NEWS)?.processor(|_: Envelope<u32>| Ok(()))?;
    ///     Ok(())
    /// }
    /// ```
    pub fn processor<P>(self, mut processor: P) -> Result<Subscription>
    where
        P: Processor<M> + Send + 'static,
        P::Future: Send + 'static,
    {
        let max_in_flight = self.options.max_in_flight();
        self.register(max_in_flight, move |message| processor.process(message))
    }

    /// Registers an asynchronous processor on the current EventLoop.
    pub fn processor_local<P>(self, mut processor: P) -> Result<Subscription>
    where
        P: Processor<M> + 'static,
        P::Future: 'static,
    {
        let max_in_flight = self.options.max_in_flight();
        self.register_local(max_in_flight, move |message| processor.process(message))
    }

    fn register<F>(
        self,
        max_in_flight: usize,
        callback: impl FnMut(M) -> F + Send + 'static,
    ) -> Result<Subscription>
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        let context = self.bus.handler_context()?;
        let (ready, inbox) = oneshot::channel();
        let task = context.spawn(run_subscription(inbox, callback, max_in_flight))?;
        self.activate(&context, ready, task)
    }

    fn register_local<F>(
        self,
        max_in_flight: usize,
        callback: impl FnMut(M) -> F + 'static,
    ) -> Result<Subscription>
    where
        F: Future<Output = Result<()>> + 'static,
    {
        let context = self.bus.handler_context()?;
        let (ready, inbox) = oneshot::channel();
        let task = context.spawn_local(run_subscription(inbox, callback, max_in_flight))?;
        self.activate(&context, ready, task)
    }

    fn activate(
        mut self,
        context: &Context,
        ready: oneshot::Sender<ConsumerState<M>>,
        task: TaskHandle<()>,
    ) -> Result<Subscription> {
        // Publish only after task admission. On a registration error, closing
        // the handoff lets the task exit without a subscription or a second error.
        let task_id = task.id();
        let mut inbox = self.bus.register_consumer(
            context,
            task_id,
            &self.address,
            self.protocol,
            self.options.capacity(),
        )?;
        inbox.exception_handler = self.exception_handler.take();
        let subscription = Subscription {
            registration: inbox.registration.clone(),
            owner: inbox.owner.clone(),
            task_id,
            done: task.shared(),
        };
        ready
            .send(inbox)
            .map_err(|_| context.scope().terminated())?;
        Ok(subscription)
    }
}

impl<M> Drop for Consumer<M> {
    fn drop(&mut self) {
        retire_exception_handler(self.exception_handler.take());
    }
}

async fn run_subscription<M, F>(
    inbox: oneshot::Receiver<ConsumerState<M>>,
    mut callback: impl FnMut(M) -> F,
    max_in_flight: usize,
) -> Result<()>
where
    F: Future<Output = Result<()>>,
{
    let Ok(mut inbox) = inbox.await else {
        return Ok(());
    };
    let mut cancellation = inbox.queue.cancellation();
    let mut in_flight = FuturesUnordered::new();
    let mut outcome = loop {
        let envelope = tokio::select! {
            biased;
            () = &mut cancellation => break inbox.cancellation_result(),
            Some(result) = in_flight.next(), if !in_flight.is_empty() => {
                if let Err(error) = result {
                    break Err(error);
                }
                continue;
            }
            envelope = inbox.receive(), if in_flight.len() < max_in_flight => envelope,
        };
        let Some(Queued { message, trace }) = envelope else {
            break Ok(());
        };
        match ProcessingFuture::start(trace, inbox.exception_handler.as_ref(), || {
            inbox.queue.can_start().then(|| callback(message))
        }) {
            Ok(Some(operation)) => in_flight.push(operation.run()),
            Ok(None) => {}
            Err(error) => break Err(error),
        }
    };
    inbox.finish_receiving().await;
    while let Some(result) = in_flight.next().await {
        outcome = outcome.and(result);
    }
    outcome
}
