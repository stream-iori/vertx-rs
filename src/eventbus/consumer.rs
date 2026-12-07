use super::envelope::Queued;
use super::message_processing::ProcessingFuture;
use super::queue::{QueueClosure, QueueState};
use super::route::{Registration, SubscriptionRegistration};
use super::{ConsumerOptions, Envelope, EventBus, RequestMessage, ResponseMessage};
use crate::context::{Context, ExceptionHandler, current_task_id, retire_exception_handler};
use crate::scope::ResourceOwner;
use crate::task::wait_with_context_check;
use crate::{CallbackOutput, Result, TaskHandle, TaskId, VertxError};
use futures::{FutureExt, future::Shared};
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
        // Discard buffered messages before draining the active handler.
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

/// Business processing of one delivered message.
///
/// The consuming API constrains the output to a synchronous result or Future.
/// A function or closure implements this trait automatically.
pub trait Processor<M> {
    /// Result or Future returned by the processor.
    type Output;

    /// Processes one message on the subscription's Context.
    fn process(&mut self, message: M) -> Self::Output;
}

impl<M, F, O> Processor<M> for F
where
    F: FnMut(M) -> O,
{
    type Output = O;

    fn process(&mut self, message: M) -> O {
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

    /// Registers a callback on this instance's current managed Context.
    /// The callback may return `Result<()>` directly or through a Future.
    /// Each callback finishes before this subscription takes its next message.
    ///
    /// The framework traces each callback and reports individual failures.
    /// Use [`Subscription::unregister`] to stop receiving and wait for cleanup.
    fn register<Output, Mode>(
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
        let task = context.spawn(run_handler(inbox, callback))?;
        self.activate(&context, ready, task)
    }

    /// Registers a callback on the current EventLoop of this instance. The
    /// callback and its Future may hold non-Send state. See [`Self::handler`].
    fn register_local<Output, Mode>(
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
        let task = context.spawn_local(run_handler(inbox, callback))?;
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

impl<T: Send + 'static> Consumer<Envelope<T>> {
    /// Handles a one-way message.
    pub fn handler<O, Mode>(
        self,
        callback: impl FnMut(Envelope<T>) -> O + Send + 'static,
    ) -> Result<Subscription>
    where
        O: CallbackOutput<(), Mode>,
        O::Future: Send + 'static,
    {
        self.processor(callback)
    }

    /// Registers a typed one-way message processor.
    pub fn processor<P, O, Mode>(self, mut processor: P) -> Result<Subscription>
    where
        P: Processor<Envelope<T>, Output = O> + Send + 'static,
        O: CallbackOutput<(), Mode>,
        O::Future: Send + 'static,
    {
        self.register(move |message| processor.process(message))
    }

    /// Handles a one-way message on the current EventLoop.
    pub fn handler_local<O, Mode>(
        self,
        callback: impl FnMut(Envelope<T>) -> O + 'static,
    ) -> Result<Subscription>
    where
        O: CallbackOutput<(), Mode>,
        O::Future: 'static,
    {
        self.processor_local(callback)
    }

    /// Registers a typed one-way message processor on the current EventLoop.
    pub fn processor_local<P, O, Mode>(self, mut processor: P) -> Result<Subscription>
    where
        P: Processor<Envelope<T>, Output = O> + 'static,
        O: CallbackOutput<(), Mode>,
        O::Future: 'static,
    {
        self.register_local(move |message| processor.process(message))
    }
}

impl<T: Send + 'static, R: Send + 'static> Consumer<RequestMessage<T, R>> {
    /// Handles a request. The framework sends its reply.
    pub fn handler<O, Mode>(
        self,
        callback: impl FnMut(Envelope<T>) -> O + Send + 'static,
    ) -> Result<Subscription>
    where
        O: CallbackOutput<ResponseMessage<R>, Mode>,
        O::Future: Send + 'static,
    {
        self.processor(callback)
    }

    /// Registers a typed request processor.
    pub fn processor<P, O, Mode>(self, mut processor: P) -> Result<Subscription>
    where
        P: Processor<Envelope<T>, Output = O> + Send + 'static,
        O: CallbackOutput<ResponseMessage<R>, Mode>,
        O::Future: Send + 'static,
    {
        self.register(move |request| {
            let (message, reply) = request.into_envelope_and_reply();
            finish_reply(processor.process(message).into_callback_future(), reply)
        })
    }

    /// Handles a request with an explicit, transferable reply handle.
    pub fn handler_manual<O, Mode>(
        self,
        callback: impl FnMut(RequestMessage<T, R>) -> O + Send + 'static,
    ) -> Result<Subscription>
    where
        O: CallbackOutput<(), Mode>,
        O::Future: Send + 'static,
    {
        self.register(callback)
    }

    /// Handles a request on the current EventLoop. The framework sends its reply.
    pub fn handler_local<O, Mode>(
        self,
        callback: impl FnMut(Envelope<T>) -> O + 'static,
    ) -> Result<Subscription>
    where
        O: CallbackOutput<ResponseMessage<R>, Mode>,
        O::Future: 'static,
    {
        self.processor_local(callback)
    }

    /// Registers a typed request processor on the current EventLoop.
    pub fn processor_local<P, O, Mode>(self, mut processor: P) -> Result<Subscription>
    where
        P: Processor<Envelope<T>, Output = O> + 'static,
        O: CallbackOutput<ResponseMessage<R>, Mode>,
        O::Future: 'static,
    {
        self.register_local(move |request| {
            let (message, reply) = request.into_envelope_and_reply();
            finish_reply(processor.process(message).into_callback_future(), reply)
        })
    }

    /// Handles a request on the current EventLoop with an explicit, transferable reply handle.
    pub fn handler_manual_local<O, Mode>(
        self,
        callback: impl FnMut(RequestMessage<T, R>) -> O + 'static,
    ) -> Result<Subscription>
    where
        O: CallbackOutput<(), Mode>,
        O::Future: 'static,
    {
        self.register_local(callback)
    }
}

async fn finish_reply<R: Send + 'static>(
    processing: impl Future<Output = Result<ResponseMessage<R>>>,
    reply: super::TypedReplyHandle<R>,
) -> Result<()> {
    let response = match processing.await {
        outcome @ (Ok(_) | Err(VertxError::RecipientFailure { .. })) => outcome,
        Err(error) => return Err(error),
    };
    match reply.complete(response) {
        Err(VertxError::ReplyClosed) => Ok(()),
        result => result,
    }
}

impl<M> Drop for Consumer<M> {
    fn drop(&mut self) {
        retire_exception_handler(self.exception_handler.take());
    }
}

async fn run_handler<M, F>(
    inbox: oneshot::Receiver<ConsumerState<M>>,
    mut callback: impl FnMut(M) -> F,
) -> Result<()>
where
    F: Future<Output = Result<()>>,
{
    let Ok(mut inbox) = inbox.await else {
        return Ok(());
    };
    let mut cancellation = inbox.queue.cancellation();
    let outcome = loop {
        let envelope = tokio::select! {
            biased;
            () = &mut cancellation => break inbox.cancellation_result(),
            envelope = inbox.receive() => envelope,
        };
        let Some(Queued { message, trace }) = envelope else {
            break Ok(());
        };
        let operation = ProcessingFuture::start(trace, inbox.exception_handler.as_ref(), || {
            inbox.queue.can_start().then(|| callback(message))
        });
        let operation = match operation {
            Ok(Some(operation)) => operation,
            Ok(None) => continue,
            Err(error) => break Err(error),
        };

        let processing = operation.run();
        tokio::pin!(processing);
        tokio::select! {
            biased;
            () = &mut cancellation => {
                let outcome = inbox.cancellation_result();
                inbox.finish_receiving().await;
                return outcome.and(processing.await);
            }
            result = &mut processing => result?,
        }
    };
    inbox.finish_receiving().await;
    outcome
}
