//! Consumer registration belongs to the Context that created this view.
use super::envelope::Extract;
use super::queue::ConsumerTask;
use super::{
    ConsumerBuilder, ConsumerOptions, EventBus, Message, MessageAddress, Receiver, Request,
    RequestAddress,
};
use crate::context::Context;
use crate::{CallbackOutput, ContextId, Result, VertxError};
use std::any::TypeId;
use std::marker::PhantomData;
use std::ops::Deref;

/// A view of the shared [`EventBus`] that can register consumers on its owning Context.
///
/// Sending uses the same router as [`crate::Vertx::event_bus`]. Registration must run
/// on the original Context. Keeping a view does not keep its deployment alive.
/// Use [`Self::shared`] to pass a send-only handle to another thread.
///
/// ```
/// use vertx_rs::{EventLoopContext, Result, eventbus::RequestAddress};
/// const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");
///
/// fn register(ctx: &EventLoopContext) -> Result<()> {
///     let event_bus = ctx.event_bus();
///     event_bus.request_consumer(&DOUBLE)?
///         .queue_capacity(16)
///         .max_concurrency(2)
///         .respond(|value| async move { value * 2 })?;
///     Ok(())
/// }
/// ```
pub struct ContextEventBus<C> {
    event_bus: EventBus,
    owner: ContextId,
    kind: PhantomData<C>,
}

impl<C> ContextEventBus<C> {
    pub(crate) fn new(ctx: &Context) -> Self {
        Self {
            event_bus: ctx.instance_event_bus().clone(),
            owner: ctx.id(),
            kind: PhantomData,
        }
    }

    /// Returns a clone of the instance bus without registration privileges.
    pub fn shared(&self) -> EventBus {
        self.event_bus.clone()
    }

    /// Configures a one-way consumer with a mailbox capacity of 256.
    /// Call `register` on this same Context when ready to receive messages.
    ///
    /// ```compile_fail,E0308
    /// use vertx_rs::EventLoopContext;
    /// fn register_without_address_type(ctx: &EventLoopContext) {
    ///     let _ = ctx.event_bus().consumer("numbers");
    /// }
    /// ```
    pub fn consumer<T: Send + 'static>(
        &self,
        address: &MessageAddress<'_, T>,
    ) -> Result<ConsumerBuilder<Message<T>, C>> {
        ConsumerBuilder::new(
            &registration_context(self.owner)?,
            address.address(),
            address.protocol(),
            Message::take_trace,
        )
    }

    /// Configures a request consumer with a mailbox capacity of 256.
    /// Call `register` or `respond` on this same Context when ready to receive messages.
    ///
    /// ```compile_fail,E0308
    /// use vertx_rs::{EventLoopContext, eventbus::MessageAddress};
    /// const NEWS: MessageAddress<u32> = MessageAddress::new("news");
    /// fn wrong_consumer(ctx: &EventLoopContext) {
    ///     let _ = ctx.event_bus().request_consumer(&NEWS);
    /// }
    /// ```
    pub fn request_consumer<Req, Resp>(
        &self,
        address: &RequestAddress<'_, Req, Resp>,
    ) -> Result<ConsumerBuilder<Request<Req, Resp>, C>>
    where
        Req: Send + 'static,
        Resp: Send + 'static,
    {
        ConsumerBuilder::new(
            &registration_context(self.owner)?,
            address.address(),
            address.protocol(),
            Request::take_trace,
        )
    }

    /// Registers a single-reader mailbox on the current Context with capacity 256.
    pub fn subscribe<T: Send + 'static>(
        &self,
        address: &MessageAddress<'_, T>,
    ) -> Result<Receiver<Message<T>>> {
        self.subscribe_with_capacity(address, ConsumerOptions::default().queue_capacity())
    }

    /// Registers a mailbox with an explicit positive bound on queued messages.
    pub fn subscribe_with_capacity<T: Send + 'static>(
        &self,
        address: &MessageAddress<'_, T>,
        capacity: usize,
    ) -> Result<Receiver<Message<T>>> {
        self.open_receiver(
            address.address(),
            address.protocol(),
            capacity,
            Message::take_trace,
        )
    }

    /// Receives requests for explicit, possibly deferred replies on the current Context.
    pub fn subscribe_requests<Q: Send + 'static, R: Send + 'static>(
        &self,
        address: &RequestAddress<'_, Q, R>,
    ) -> Result<Receiver<Request<Q, R>>> {
        self.subscribe_requests_with_capacity(address, ConsumerOptions::default().queue_capacity())
    }

    /// Registers a single-reader request mailbox with the specified capacity.
    pub fn subscribe_requests_with_capacity<Q: Send + 'static, R: Send + 'static>(
        &self,
        address: &RequestAddress<'_, Q, R>,
        capacity: usize,
    ) -> Result<Receiver<Request<Q, R>>> {
        self.open_receiver(
            address.address(),
            address.protocol(),
            capacity,
            Request::take_trace,
        )
    }

    fn open_receiver<M: Send + 'static>(
        &self,
        address: &str,
        protocol: TypeId,
        capacity: usize,
        extract: Extract<M>,
    ) -> Result<Receiver<M>> {
        ConsumerOptions::new()
            .with_queue_capacity(capacity)
            .validate()?;
        let ctx = registration_context(self.owner)?;
        self.event_bus.register_consumer(
            &ctx,
            ConsumerTask::Pull,
            address,
            protocol,
            capacity,
            extract,
        )
    }
}

impl<C> Clone for ContextEventBus<C> {
    fn clone(&self) -> Self {
        Self {
            event_bus: self.shared(),
            owner: self.owner,
            kind: PhantomData,
        }
    }
}

impl<C> Deref for ContextEventBus<C> {
    type Target = EventBus;

    fn deref(&self) -> &Self::Target {
        &self.event_bus
    }
}

// Resolve by identity at the point of use so neither a view nor a pending
// builder needs a strong reference to the deployment or its executor.
pub(super) fn registration_context(owner: ContextId) -> Result<Context> {
    let ctx = Context::current()
        .filter(|ctx| ctx.id() == owner)
        .ok_or(VertxError::ContextMismatch)?;
    ctx.check_current()?;
    Ok(ctx)
}

fn automatic<Q, R: Send + 'static, F: FnMut(Q) -> Fut, Fut: Future<Output = R>>(
    request: Request<Q, R>,
    handler: &mut F,
) -> impl Future<Output = Result<()>> + use<Q, R, F, Fut> {
    let (body, _, reply_sender) = request.into_parts();
    let output = handler(body);
    async move { reply_sender.automatic(output.await) }
}

macro_rules! registrations {
    ($context:ty $(, $send:ident)?) => {
        impl ContextEventBus<$context> {
            /// Registers a one-way handler and returns its active subscription.
            /// The callback can return a result directly or through a future.
            /// Messages run serially by default. Worker handlers and their futures
            /// must be Send. EventLoop handlers can capture thread-local state.
            pub fn on_message<T, Output, Mode>(
                &self,
                address: &MessageAddress<'_, T>,
                callback: impl FnMut(Message<T>) -> Output $(+ $send)? + 'static,
            ) -> Result<super::Subscription>
            where
                T: Send + 'static,
                Output: CallbackOutput<(), Mode>,
                Output::Future: 'static $(+ $send)?,
            {
                self.consumer(address)?.register(callback)
            }

            /// Registers a serial handler for explicit replies, failures or deferred replies.
            /// Use [`Self::respond`] for automatic replies from a body-only callback.
            pub fn on_request<Q, R, Output, Mode>(
                &self,
                address: &RequestAddress<'_, Q, R>,
                callback: impl FnMut(Request<Q, R>) -> Output $(+ $send)? + 'static,
            ) -> Result<super::Subscription>
            where
                Q: Send + 'static,
                R: Send + 'static,
                Output: CallbackOutput<(), Mode>,
                Output::Future: 'static $(+ $send)?,
            {
                self.request_consumer(address)?.register(callback)
            }

            /// Registers a service that returns the reply body, including typed domain errors.
            /// Local handlers can capture non-Send state. Worker handlers and their futures must be Send.
            /// If the requester has left, a late reply is counted and the service continues.
            pub fn respond<Q, R, F, Fut>(
                &self,
                address: &RequestAddress<'_, Q, R>,
                f: F,
            ) -> Result<super::Subscription>
            where
                Q: Send + 'static,
                R: Send + 'static,
                F: FnMut(Q) -> Fut $(+ $send)? + 'static,
                Fut: Future<Output = R> $(+ $send)? + 'static,
            {
                self.request_consumer(address)?.respond(f)
            }
        }

        impl<Q: Send + 'static, R: Send + 'static> ConsumerBuilder<Request<Q, R>, $context> {
            /// Registers an asynchronous body handler and replies with its output.
            /// Late replies are counted without failing the handler.
            pub fn respond<F, Fut>(self, mut handler: F) -> Result<super::Subscription>
            where
                F: FnMut(Q) -> Fut $(+ $send)? + 'static,
                Fut: Future<Output = R> $(+ $send)? + 'static,
            {
                self.register(move |request| automatic(request, &mut handler))
            }
        }
    };
}

registrations!(crate::EventLoopContext);
registrations!(crate::WorkerContext, Send);
