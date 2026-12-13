use super::Receiver;
use super::budget::{EventLoopBudget, ReceiveBudget, WorkerBudget};
use super::envelope::Extract;
use super::message_processing::Handler;
use super::queue::{ConsumerTask, QueueClosure};
use super::route::SubscriptionRegistration;
use super::trace::Incoming;
use super::{ConsumerOptions, EventBus};
use crate::context::{Context, current_task_id};
use crate::scope::ResourceOwner;
use crate::task::wait_with_context_check;
use crate::{CallbackOutput, ManagedTask, Result, TaskId, VertxError};
use futures::{FutureExt, StreamExt, future::Shared, stream::FuturesUnordered};
use std::any::TypeId;
use std::future::{Future, poll_fn};
use std::task::Poll;

use tokio::sync::oneshot;

/// A running EventBus subscription with shared cleanup results.
/// Dropping the handle leaves the subscription managed by its scope.
#[derive(Clone)]
pub struct Subscription {
    registration: SubscriptionRegistration,
    owner: ResourceOwner,
    task_id: TaskId,
    done: Shared<ManagedTask<()>>,
}

impl Subscription {
    /// Removes the route on first poll and waits for callbacks already running.
    pub fn unsubscribe(&self) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        let subscription = self.clone();
        async move {
            if current_task_id() == Some(subscription.task_id) {
                return Err(VertxError::WouldDeadlock);
            }
            subscription.begin_unsubscribe();
            subscription.wait_closed().await
        }
    }

    /// Immediately removes the route and discards buffered messages.
    pub fn begin_unsubscribe(&self) {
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
    }

    /// Waits for the consumer task's cleanup and returns its recorded outcome.
    /// Returns [`VertxError::WouldDeadlock`] from this subscription's own task.
    pub fn wait_closed(&self) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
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
/// Activate the route on the creating Context with `register`, or use `respond`
/// for automatic replies to requests. Dropping an unused builder has no effect.
/// Invalid capacity or concurrency returns [`VertxError::InvalidOptions`] at activation.
#[must_use = "call register or respond to activate this subscription"]
pub struct ConsumerBuilder<M, C = crate::EventLoopContext> {
    owner: crate::ContextId,
    _kind: std::marker::PhantomData<fn() -> C>,
    event_bus: EventBus,
    address: String,
    protocol: TypeId,
    options: ConsumerOptions,
    extract: Extract<M>,
}

impl<M: Send + 'static, C> ConsumerBuilder<M, C> {
    pub(super) fn new(
        ctx: &Context,
        address: &str,
        protocol: TypeId,
        extract: Extract<M>,
    ) -> Result<Self> {
        let event_bus = ctx.instance_event_bus();
        event_bus.ensure_open()?;
        Ok(Self {
            owner: ctx.id(),
            _kind: std::marker::PhantomData,
            event_bus: event_bus.clone(),
            address: address.into(),
            protocol,
            options: ConsumerOptions::default(),
            extract,
        })
    }

    /// Returns the configured address.
    pub fn address(&self) -> &str {
        &self.address
    }

    /// Sets the mailbox capacity. Registration checks Tokio's permit bounds.
    pub fn queue_capacity(mut self, capacity: usize) -> Self {
        self.options = self.options.with_queue_capacity(capacity);
        self
    }

    /// Sets the maximum number of overlapping handler futures. Must be positive.
    pub fn max_concurrency(mut self, limit: usize) -> Self {
        self.options = self.options.with_max_concurrency(limit);
        self
    }

    /// Replaces both settings. Later individual setters override the corresponding values.
    pub fn options(mut self, options: ConsumerOptions) -> Self {
        self.options = options;
        self
    }

    fn registration_context(&self) -> Result<Context> {
        self.options.validate()?;
        super::context_bus::registration_context(self.owner)
    }

    fn activate(
        self,
        context: &Context,
        ready: oneshot::Sender<Receiver<M>>,
        task: ManagedTask<()>,
    ) -> Result<Subscription> {
        // Publish only after task admission. On a registration error, closing
        // the handoff lets the task exit without a subscription or a second error.
        let task_id = task.id();
        let inbox = self.event_bus.register_consumer(
            context,
            ConsumerTask::Handler {
                id: task_id,
                serial: self.options.max_concurrency() == 1,
            },
            &self.address,
            self.protocol,
            self.options.queue_capacity(),
            self.extract,
        )?;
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

impl<M: Send + 'static> ConsumerBuilder<M, crate::WorkerContext> {
    /// Registers a callback on the current managed Context.
    ///
    /// The callback can return a result directly or through a Future. Messages
    /// start in mailbox order and can overlap up to the subscription's limit.
    ///
    /// ```
    /// use vertx_rs::{WorkerContext, eventbus::MessageAddress, Result};
    /// const NEWS: MessageAddress<u32> = MessageAddress::new("news");
    /// fn register(ctx: &WorkerContext) -> Result<()> {
    ///     ctx.event_bus().consumer(&NEWS)?.register(|message| {
    ///         println!("{}", message.into_body());
    ///         Ok(())
    ///     })?;
    ///     ctx.event_bus().consumer(&NEWS)?.register(|message| async move {
    ///         tokio::task::yield_now().await;
    ///         println!("{}", message.into_body());
    ///         Ok(())
    ///     })?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// ```compile_fail,E0277
    /// use vertx_rs::{WorkerContext, eventbus::MessageAddress, Result};
    /// const NEWS: MessageAddress<u32> = MessageAddress::new("news");
    /// fn register(ctx: &WorkerContext) -> Result<()> {
    ///     ctx.event_bus().consumer(&NEWS)?.register(|message| message.into_body())?;
    ///     Ok(())
    /// }
    /// ```
    pub fn register<Output, Mode>(
        self,
        mut callback: impl FnMut(M) -> Output + Send + 'static,
    ) -> Result<Subscription>
    where
        Output: CallbackOutput<(), Mode>,
        Output::Future: Send + 'static,
    {
        let context = self.registration_context()?;
        let (ready, inbox) = oneshot::channel();
        let callback = move |message| callback(message).into_callback_future();
        let task = context.spawn(run_subscription(
            inbox,
            WorkerBudget::default(),
            callback,
            self.options.max_concurrency(),
            Output::IMMEDIATE,
        ))?;
        self.activate(&context, ready, task)
    }
}
impl<M: Send + 'static> ConsumerBuilder<M, crate::EventLoopContext> {
    /// Registers a callback on the current EventLoop.
    ///
    /// The callback and its Future can hold thread-local state.
    pub fn register<Output, Mode>(
        self,
        mut callback: impl FnMut(M) -> Output + 'static,
    ) -> Result<Subscription>
    where
        Output: CallbackOutput<(), Mode>,
        Output::Future: 'static,
    {
        let context = self.registration_context()?;
        let (ready, inbox) = oneshot::channel();
        let callback = move |message| callback(message).into_callback_future();
        let task = context.spawn_local(run_subscription(
            inbox,
            EventLoopBudget,
            callback,
            self.options.max_concurrency(),
            Output::IMMEDIATE,
        ))?;
        self.activate(&context, ready, task)
    }
}

#[inline]
fn receive<M>(
    inbox: &mut Receiver<M>,
    budget: &mut impl ReceiveBudget,
    mut cancellation: std::pin::Pin<&mut impl Future<Output = ()>>,
) -> impl Future<Output = Option<(M, Option<Incoming>)>> {
    poll_fn(move |cx| {
        if !inbox.queue.can_start() {
            return Poll::Ready(None);
        }
        budget.poll_next(cx, |cx| inbox.poll_receive(cx, cancellation.as_mut()))
    })
}

async fn run_subscription<M, F>(
    inbox: oneshot::Receiver<Receiver<M>>,
    mut budget: impl ReceiveBudget,
    mut callback: impl FnMut(M) -> F,
    max_concurrency: usize,
    immediate: bool,
) -> Result<()>
where
    F: Future<Output = Result<()>>,
{
    let Ok(mut inbox) = inbox.await else {
        return Ok(());
    };
    let ctx = Context::current().ok_or(VertxError::ContextMismatch)?;
    let handler = Handler {
        context: &ctx,
        has_dispatch: super::trace::has_dispatch(),
    };
    let queue = inbox.queue.clone();
    let mut cancel = std::pin::pin!(queue.cancelled());
    if immediate || max_concurrency == 1 {
        let result = loop {
            let Some((message, trace)) = receive(&mut inbox, &mut budget, cancel.as_mut()).await
            else {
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
                // Poll the pinned operation once per turn. Only a suspended
                // handler needs to register for mailbox cancellation.
                let completed = poll_fn(|cx| {
                    if let Poll::Ready(result) = work.as_mut().poll(cx) {
                        return Poll::Ready(Some(result));
                    }
                    cancel.as_mut().poll(cx).map(|()| None)
                })
                .await;
                let Some(result) = completed else {
                    // The active callback may depend on a queued reply closing.
                    let result = inbox.cancellation_result();
                    inbox.finish_receiving().await;
                    return result.and(work.await);
                };
                result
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
            envelope = receive(&mut inbox, &mut budget, no_cancel.as_mut()), if in_flight.len() < max_concurrency => envelope,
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
