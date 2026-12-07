use super::envelope::Queued;
use super::message_processing::ProcessingFuture;
use super::queue::{QueueClosure, QueueState};
use super::route::{Registration, SubscriptionRegistration};
use super::{ConsumerOptions, EventBus};
use crate::context::{Context, ExceptionHandler, current_task_id, retire_exception_handler};
use crate::scope::ResourceOwner;
use crate::task::wait_with_context_check;
use crate::{CallbackOutput, Result, TaskHandle, TaskId, VertxError};
use futures::{FutureExt, StreamExt, future::Shared, stream::FuturesUnordered};
use std::any::TypeId;
use std::future::Future;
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
        // Discard buffered messages before draining active handlers.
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

    /// Registers a callback on the current managed Context.
    ///
    /// The callback can return a result directly or through a Future. Messages
    /// start in mailbox order and can overlap up to the subscription's limit.
    ///
    /// ```
    /// use vertx_rs::{EventBus, MessageAddress, Result};
    /// const NEWS: MessageAddress<u32> = MessageAddress::new("news");
    /// fn register(bus: &EventBus) -> Result<()> {
    ///     bus.consumer(&NEWS)?.handler(|message| {
    ///         println!("{}", message.into_body());
    ///         Ok(())
    ///     })?;
    ///     bus.consumer(&NEWS)?.handler(|message| async move {
    ///         tokio::task::yield_now().await;
    ///         println!("{}", message.into_body());
    ///         Ok(())
    ///     })?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// ```compile_fail,E0277
    /// use vertx_rs::{EventBus, MessageAddress, Result};
    /// const NEWS: MessageAddress<u32> = MessageAddress::new("news");
    /// fn register(bus: &EventBus) -> Result<()> {
    ///     bus.consumer(&NEWS)?.handler(|message| message.into_body())?;
    ///     Ok(())
    /// }
    /// ```
    pub fn handler<Output, Mode>(
        self,
        mut callback: impl FnMut(M) -> Output + Send + 'static,
    ) -> Result<Subscription>
    where
        Output: CallbackOutput<(), Mode>,
        Output::Future: Send + 'static,
    {
        let context = self.bus.handler_context()?;
        let (ready, inbox) = oneshot::channel();
        let callback = move |message| callback(message).into_callback_future();
        let task = context.spawn(run_subscription(
            inbox,
            callback,
            self.options.max_in_flight(),
        ))?;
        self.activate(&context, ready, task)
    }

    /// Registers a callback on the current EventLoop.
    ///
    /// The callback and its Future can hold thread-local state. See [`Self::handler`].
    pub fn handler_local<Output, Mode>(
        self,
        mut callback: impl FnMut(M) -> Output + 'static,
    ) -> Result<Subscription>
    where
        Output: CallbackOutput<(), Mode>,
        Output::Future: 'static,
    {
        let context = self.bus.handler_context()?;
        let (ready, inbox) = oneshot::channel();
        let callback = move |message| callback(message).into_callback_future();
        let task = context.spawn_local(run_subscription(
            inbox,
            callback,
            self.options.max_in_flight(),
        ))?;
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
