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
pub struct ContextEventBus<C> {
    bus: EventBus,
    owner: ContextId,
    kind: PhantomData<C>,
}

impl<C> ContextEventBus<C> {
    pub(crate) fn new(ctx: &Context) -> Self {
        Self {
            bus: ctx.instance_event_bus().clone(),
            owner: ctx.id(),
            kind: PhantomData,
        }
    }

    /// Returns a clone of the instance bus without registration privileges.
    pub fn shared(&self) -> EventBus {
        self.bus.clone()
    }
}

impl<C> Clone for ContextEventBus<C> {
    fn clone(&self) -> Self {
        Self {
            bus: self.shared(),
            owner: self.owner,
            kind: PhantomData,
        }
    }
}

impl<C> Deref for ContextEventBus<C> {
    type Target = EventBus;

    fn deref(&self) -> &Self::Target {
        &self.bus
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
    let (body, _, reply) = request.into_parts();
    let output = handler(body);
    async move { reply.automatic(output.await) }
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
                self.consumer_builder(address)?.register(callback)
            }

            /// Registers a one-way handler with explicit queue capacity and concurrency.
            pub fn on_message_with_options<T, Output, Mode>(
                &self,
                address: &MessageAddress<'_, T>,
                options: ConsumerOptions,
                callback: impl FnMut(Message<T>) -> Output $(+ $send)? + 'static,
            ) -> Result<super::Subscription>
            where
                T: Send + 'static,
                Output: CallbackOutput<(), Mode>,
                Output::Future: 'static $(+ $send)?,
            {
                self.consumer_builder_with_options(address, options)?.register(callback)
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
                self.request_consumer_builder(address)?.register(callback)
            }

            /// Registers an explicit reply handler with custom queue capacity and concurrency.
            pub fn on_request_with_options<Q, R, Output, Mode>(
                &self,
                address: &RequestAddress<'_, Q, R>,
                options: ConsumerOptions,
                callback: impl FnMut(Request<Q, R>) -> Output $(+ $send)? + 'static,
            ) -> Result<super::Subscription>
            where
                Q: Send + 'static,
                R: Send + 'static,
                Output: CallbackOutput<(), Mode>,
                Output::Future: 'static $(+ $send)?,
            {
                self.request_consumer_builder_with_options(address, options)?.register(callback)
            }

            /// Configures a one-way consumer with a mailbox capacity of 256.
            /// Call `register` on this same Context when ready to receive messages.
            ///
            /// ```compile_fail,E0308
            /// use vertx_rs::EventLoopContext;
            /// fn register_without_address_type(ctx: &EventLoopContext) {
            ///     let _ = ctx.event_bus().consumer_builder("numbers");
            /// }
            /// ```
            pub fn consumer_builder<T: Send + 'static>(
                &self,
                address: &MessageAddress<'_, T>,
            ) -> Result<ConsumerBuilder<Message<T>, $context>> {
                self.consumer_builder_with_options(address, ConsumerOptions::default())
            }

            /// Configures a one-way consumer with an explicit mailbox capacity.
            /// A capacity outside `1..=Semaphore::MAX_PERMITS` returns `InvalidOptions`.
            pub fn consumer_builder_with_options<T: Send + 'static>(
                &self,
                address: &MessageAddress<'_, T>,
                options: ConsumerOptions,
            ) -> Result<ConsumerBuilder<Message<T>, $context>> {
                ConsumerBuilder::new(
                    &registration_context(self.owner)?,
                    address.address(),
                    address.protocol(),
                    options,
                    Message::take_trace,
                )
            }

            /// Configures a request consumer with a mailbox capacity of 256.
            /// Call `register` on this same Context when ready to receive messages.
            ///
            /// ```compile_fail,E0308
            /// use vertx_rs::{EventLoopContext, eventbus::MessageAddress};
            /// const NEWS: MessageAddress<u32> = MessageAddress::new("news");
            /// fn wrong_consumer(ctx: &EventLoopContext) {
            ///     let _ = ctx.event_bus().request_consumer_builder(&NEWS);
            /// }
            /// ```
            pub fn request_consumer_builder<Req, Resp>(
                &self,
                address: &RequestAddress<'_, Req, Resp>,
            ) -> Result<ConsumerBuilder<Request<Req, Resp>, $context>>
            where
                Req: Send + 'static,
                Resp: Send + 'static,
            {
                self.request_consumer_builder_with_options(address, ConsumerOptions::default())
            }

            /// Configures a request consumer with an explicit mailbox capacity.
            /// A capacity outside `1..=Semaphore::MAX_PERMITS` returns `InvalidOptions`.
            pub fn request_consumer_builder_with_options<Req, Resp>(
                &self,
                address: &RequestAddress<'_, Req, Resp>,
                options: ConsumerOptions,
            ) -> Result<ConsumerBuilder<Request<Req, Resp>, $context>>
            where
                Req: Send + 'static,
                Resp: Send + 'static,
            {
                ConsumerBuilder::new(
                    &registration_context(self.owner)?,
                    address.address(),
                    address.protocol(),
                    options,
                    Request::take_trace,
                )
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
                self.respond_with_options(address, ConsumerOptions::default(), f)
            }

            /// Automatically replies using explicit mailbox and concurrency settings.
            pub fn respond_with_options<Q, R, F, Fut>(
                &self,
                address: &RequestAddress<'_, Q, R>,
                options: ConsumerOptions,
                mut f: F,
            ) -> Result<super::Subscription>
            where
                Q: Send + 'static,
                R: Send + 'static,
                F: FnMut(Q) -> Fut $(+ $send)? + 'static,
                Fut: Future<Output = R> $(+ $send)? + 'static,
            {
                self.on_request_with_options(address, options, move |req| automatic(req, &mut f))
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
                ConsumerOptions::new().with_queue_capacity(capacity).validate()?;
                let ctx = registration_context(self.owner)?;
                self.bus.register_consumer(
                    &ctx,
                    ConsumerTask::Pull,
                    address,
                    protocol,
                    capacity,
                    extract,
                )
            }
        }
    };
}

registrations!(crate::EventLoopContext);
registrations!(crate::WorkerContext, Send);
