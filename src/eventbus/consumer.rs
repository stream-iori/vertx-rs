use super::message_processing::HandlerActivity;
use super::queue::{ConsumerTask, QueueClosure};
use super::route::SubscriptionRegistration;
use super::{Address, EventBus, Receiver};
use crate::context::{Context, current_task_id};
use crate::scope::ResourceOwner;
use crate::task::wait_with_context_check;
use crate::{CallbackOutput, ManagedTask, Result, TaskId, VertxError};
use futures::future::Shared;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use std::any::TypeId;
use std::future::{Future, poll_fn};
use std::marker::PhantomData;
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
/// Activate the route on the creating Context with [`Self::register`] or [`Self::receiver`].
/// Handlers stay on the registering EventLoop and may capture non-Send state.
/// Dropping an unused builder has no effect.
/// Invalid capacity or concurrency returns [`VertxError::InvalidOptions`] at activation.
#[must_use = "call register or receiver to activate this subscription"]
pub struct ConsumerBuilder<M> {
    owner: crate::ContextId,
    event_bus: EventBus,
    address: String,
    protocol: TypeId,
    capacity: usize,
    max_concurrency: Option<usize>,
    message: PhantomData<fn(M) -> M>,
}

impl<M: Send + 'static> ConsumerBuilder<M> {
    pub(super) fn new(event_bus: &EventBus, address: &impl Address<Item = M>) -> Result<Self> {
        let binding = address.binding();
        let owner = event_bus.registration_context()?.id();
        event_bus.ensure_open()?;
        Ok(Self {
            owner,
            event_bus: event_bus.clone(),
            address: binding.name.into(),
            protocol: binding.protocol,
            capacity: 256,
            max_concurrency: None,
            message: PhantomData,
        })
    }

    /// Returns the configured address.
    pub fn address(&self) -> &str {
        &self.address
    }

    /// Sets the mailbox capacity. Registration checks Tokio's permit bounds.
    pub fn queue_capacity(mut self, capacity: usize) -> Self {
        self.capacity = capacity;
        self
    }

    /// Limits overlapping handler futures to a positive number.
    /// This setting is valid only with [`Self::register`].
    pub fn max_concurrency(mut self, limit: usize) -> Self {
        self.max_concurrency = Some(limit);
        self
    }

    fn registration_context(&self) -> Result<Context> {
        if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&self.capacity) {
            return Err(VertxError::InvalidOptions(
                "consumer capacity must be in 1..=Semaphore::MAX_PERMITS".into(),
            ));
        }
        let ctx = self.event_bus.registration_context()?;
        if ctx.id() != self.owner {
            return Err(VertxError::ContextMismatch);
        }
        Ok(ctx)
    }

    /// Registers a single-reader mailbox immediately on the creating Context.
    /// The default capacity is 256. Dropping the receiver unregisters it.
    /// No callback task is started. Any explicit [`Self::max_concurrency`] setting
    /// returns [`VertxError::InvalidOptions`], since the caller drives reads.
    /// Also fails for invalid capacity, a different Context, a conflicting
    /// address protocol, or a closing scope or bus.
    pub fn receiver(self) -> Result<Receiver<M>> {
        if self.max_concurrency.is_some() {
            return Err(VertxError::InvalidOptions(
                "max_concurrency applies only to callback consumers".into(),
            ));
        }
        let ctx = self.registration_context()?;
        self.event_bus.register_consumer(
            &ctx,
            ConsumerTask::Pull,
            &self.address,
            self.protocol,
            self.capacity,
        )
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
                serial: self.max_concurrency == Some(1),
            },
            &self.address,
            self.protocol,
            self.capacity,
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

    /// Registers a callback on the current managed Context.
    /// The callback and its future can hold non-Send state. Messages must be Send.
    ///
    /// The callback returns `Result<()>` directly or through a Future. Messages
    /// start in mailbox order. By default, pending Futures do not delay the next
    /// message and may accumulate without bound. Use [`Self::max_concurrency`]
    /// to limit overlap or set it to one for strictly serial processing.
    /// For requests, send the response with [`Request::reply`](super::Request::reply)
    /// or [`Request::fail`](super::Request::fail). Returning `Ok(())` alone sends nothing.
    ///
    /// A callback that returns [`VertxError::ReplyClosed`] ends the current exchange
    /// without raising an exception. Other unexpected errors and panics are reported
    /// to the Context. The subscription continues in either case.
    ///
    /// ```
    /// use vertx_rs::{eventbus::{EventBus, MessageAddress}, Result};
    /// const NEWS: MessageAddress<u32> = MessageAddress::new("news");
    /// fn register(event_bus: &EventBus) -> Result<()> {
    ///     event_bus.consumer(&NEWS)?.register(|message| {
    ///         println!("{}", message.into_body());
    ///         Ok(())
    ///     })?;
    ///     event_bus.consumer(&NEWS)?.register(|message| async move {
    ///         tokio::task::yield_now().await;
    ///         println!("{}", message.into_body());
    ///         Ok(())
    ///     })?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// ```compile_fail,E0277
    /// use vertx_rs::{eventbus::{EventBus, MessageAddress}, Result};
    /// const NEWS: MessageAddress<u32> = MessageAddress::new("news");
    /// fn register(event_bus: &EventBus) -> Result<()> {
    ///     event_bus.consumer(&NEWS)?.register(|message| message.into_body())?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// ```
    /// use std::{cell::Cell, rc::Rc};
    /// use vertx_rs::{eventbus::EventBus, Result, eventbus::RequestAddress};
    /// fn register(bus: &EventBus) -> Result<()> {
    ///     let count = Rc::new(Cell::new(0));
    ///     let address = RequestAddress::<(), u32>::new("count");
    ///     bus.consumer(&address)?.register(move |request| {
    ///         let count = Rc::clone(&count);
    ///         async move {
    ///             tokio::task::yield_now().await;
    ///             count.set(count.get() + 1);
    ///             request.reply(count.get())
    ///         }
    ///     })?;
    ///     Ok(())
    /// }
    /// ```
    pub fn register<Output, Mode>(
        self,
        mut callback: impl FnMut(M) -> Output + 'static,
    ) -> Result<Subscription>
    where
        Output: CallbackOutput<(), Mode>,
        Output::Future: 'static,
    {
        let max_concurrency = self.max_concurrency.unwrap_or(usize::MAX);
        if max_concurrency == 0 {
            return Err(VertxError::InvalidOptions(
                "consumer max_concurrency must be positive".into(),
            ));
        }
        let context = self.registration_context()?;
        let (ready, inbox) = oneshot::channel();
        let callback = move |message| callback(message).into_callback_future();
        let task = context.spawn_local(run_subscription(
            inbox,
            callback,
            max_concurrency,
            Output::IMMEDIATE,
        ))?;
        self.activate(&context, ready, task)
    }
}

#[inline]
fn receive<M>(
    inbox: &mut Receiver<M>,
    mut cancellation: std::pin::Pin<&mut impl Future<Output = ()>>,
) -> impl Future<Output = Option<M>> {
    poll_fn(move |cx| {
        if !inbox.queue.can_start() {
            return Poll::Ready(None);
        }
        inbox.poll_receive(cx, cancellation.as_mut())
    })
}

async fn run_subscription<M, F>(
    inbox: oneshot::Receiver<Receiver<M>>,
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
    let queue = inbox.queue.clone();
    let mut cancel = std::pin::pin!(queue.cancelled());
    if immediate || max_concurrency == 1 {
        let result = loop {
            let Some(message) = receive(&mut inbox, cancel.as_mut()).await else {
                break inbox.cancellation_result();
            };
            let result = if immediate {
                HandlerActivity::new(&ctx).immediate(|| {
                    if !queue.can_start() {
                        return Ok(());
                    }
                    callback(message)
                        .now_or_never()
                        .expect("synchronous callback")
                })
            } else {
                let Some(operation) = HandlerActivity::new(&ctx)
                    .start(|| queue.can_start().then(|| callback(message)))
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
    const FIRST_WARNING: usize = 256;
    let mut next_warning = FIRST_WARNING;
    let mut outcome = loop {
        let envelope = tokio::select! {
            biased;
            () = &mut cancel => break inbox.cancellation_result(),
            Some(result) = in_flight.next(), if !in_flight.is_empty() => {
                if let Err(error) = result {
                    break Err(error);
                }
                if in_flight.len() < FIRST_WARNING / 2 {
                    next_warning = FIRST_WARNING;
                }
                continue;
            }
            envelope = receive(&mut inbox, no_cancel.as_mut()), if in_flight.len() < max_concurrency => envelope,
        };
        let Some(message) = envelope else {
            break inbox.cancellation_result();
        };
        if let Some(operation) =
            HandlerActivity::new(&ctx).start(|| queue.can_start().then(|| callback(message)))
        {
            in_flight.push(operation.run());
            // Warn on growth, without logging each time load hovers around a threshold.
            if in_flight.len() == next_warning {
                let _ = crate::diagnostics::catch_panic(|| {
                    tracing::warn!(
                        address = %inbox.registration.address,
                        context_id = %ctx.id(),
                        subscription_id = inbox.registration.id.0,
                        in_flight = in_flight.len(),
                        "EventBus handler backlog"
                    );
                });
                next_warning = next_warning.saturating_mul(2);
            }
        }
    };
    inbox.finish_receiving().await;
    while let Some(result) = in_flight.next().await {
        outcome = outcome.and(result);
    }
    outcome
}
