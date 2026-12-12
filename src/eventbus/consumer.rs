use super::Receiver;
use super::envelope::Extract;
use super::message_processing::Handler;
use super::queue::{ConsumerTask, QueueClosure};
use super::route::SubscriptionRegistration;
use super::{ConsumerOptions, EventBus};
use crate::context::{Context, ExceptionHandler, current_task_id, retire_exception_handler};
use crate::scope::ResourceOwner;
use crate::task::wait_with_context_check;
use crate::{CallbackOutput, Result, TaskHandle, TaskId, VertxError};
use futures::{FutureExt, StreamExt, future::Shared, stream::FuturesUnordered};
use std::any::TypeId;
use std::future::Future;

use std::sync::Arc;
use tokio::sync::oneshot;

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

/// Configuration for a subscription that receives messages of type `M`.
///
/// Register the route with `handler` or `handler_local`.
pub struct Consumer<M> {
    bus: EventBus,
    address: String,
    protocol: TypeId,
    options: ConsumerOptions,
    exception_handler: Option<ExceptionHandler>,
    extract: Extract<M>,
}

impl<M: Send + 'static> Consumer<M> {
    pub(super) fn new(
        bus: &EventBus,
        address: &str,
        protocol: TypeId,
        options: ConsumerOptions,
        extract: Extract<M>,
    ) -> Result<Self> {
        options.validate()?;
        bus.ensure_open()?;
        Ok(Self {
            bus: bus.clone(),
            address: address.into(),
            protocol,
            options,
            exception_handler: None,
            extract,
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
            Output::IMMEDIATE,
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
            Output::IMMEDIATE,
        ))?;
        self.activate(&context, ready, task)
    }

    fn activate(
        mut self,
        context: &Context,
        ready: oneshot::Sender<Receiver<M>>,
        task: TaskHandle<()>,
    ) -> Result<Subscription> {
        // Publish only after task admission. On a registration error, closing
        // the handoff lets the task exit without a subscription or a second error.
        let task_id = task.id();
        let mut inbox = self.bus.register_consumer(
            context,
            ConsumerTask::Handler {
                id: task_id,
                serial: self.options.max_in_flight() == 1,
            },
            &self.address,
            self.protocol,
            self.options.capacity(),
            self.extract,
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
    inbox: oneshot::Receiver<Receiver<M>>,
    mut callback: impl FnMut(M) -> F,
    max_in_flight: usize,
    immediate: bool,
) -> Result<()>
where
    F: Future<Output = Result<()>>,
{
    let Ok(mut inbox) = inbox.await else {
        return Ok(());
    };
    let ctx = Context::current().ok_or(VertxError::ContextMismatch)?;
    let hook = std::mem::DropGuard::new(inbox.exception_handler.take(), retire_exception_handler);
    let handler = Handler {
        context: &ctx,
        hook: hook.as_ref(),
        has_dispatch: super::trace::has_dispatch(),
    };
    let queue = inbox.queue.clone();
    let mut cancel = std::pin::pin!(queue.cancelled());
    if immediate || max_in_flight == 1 {
        let result = loop {
            let Some((message, trace)) = inbox.receive(cancel.as_mut()).await else {
                break inbox.cancellation_result();
            };
            let result = if immediate {
                handler.immediate(trace, || {
                    if !queue.can_start() {
                        return Ok(());
                    }
                    callback(message)
                        .now_or_never()
                        .expect("synchronous callback")
                })
            } else {
                let Some(operation) =
                    handler.start(trace, || queue.can_start().then(|| callback(message)))
                else {
                    continue;
                };
                let mut work = std::pin::pin!(operation.run());
                tokio::select! {
                    biased;
                    result = &mut work => result,
                    () = &mut cancel => {
                        // Discard queued requests before waiting for the active
                        // callback. It may depend on the queued replies closing.
                        let result = inbox.cancellation_result();
                        inbox.finish_receiving().await;
                        return result.and(work.await);
                    }
                }
            };
            if let Err(error) = result {
                break Err(error);
            }
        };
        inbox.finish_receiving().await;
        return result;
    }

    let mut no_cancel = std::pin::pin!(std::future::pending());
    let mut in_flight = FuturesUnordered::new();
    let mut outcome = loop {
        let envelope = tokio::select! {
            biased;
            () = &mut cancel => break inbox.cancellation_result(),
            Some(result) = in_flight.next(), if !in_flight.is_empty() => {
                if let Err(error) = result { break Err(error); }
                continue;
            }
            envelope = inbox.receive(no_cancel.as_mut()), if in_flight.len() < max_in_flight => envelope,
        };
        let Some((message, trace)) = envelope else {
            break inbox.cancellation_result();
        };
        if let Some(operation) =
            handler.start(trace, || queue.can_start().then(|| callback(message)))
        {
            in_flight.push(operation.run());
        }
    };
    inbox.finish_receiving().await;
    while let Some(result) = in_flight.next().await {
        outcome = outcome.and(result);
    }
    outcome
}
