//! Typed registration on the current Context of the bus owner.
use super::queue::ConsumerTask;
use super::{
    Address, ConsumerBuilder, ConsumerOptions, EventBus, Message, MessageAddress, Receiver,
    Request, RequestAddress, Subscription,
};
use crate::context::Context;
use crate::{CallbackOutput, Result, VertxError};
use std::sync::Arc;

impl EventBus {
    pub(super) fn registration_context(&self) -> Result<Context> {
        let ctx = Context::current()
            .filter(|ctx| Arc::ptr_eq(self.router(), ctx.instance_event_bus().router()))
            .ok_or(VertxError::ContextMismatch)?;
        ctx.check_current()?;
        Ok(ctx)
    }

    /// Configures a callback consumer for a message or request address.
    /// The default capacity is 256. Call [`ConsumerBuilder::register`] or, for a
    /// request address, [`ConsumerBuilder::respond`] on the creating Context to
    /// activate the route. Creating the builder requires a managed Context of
    /// this instance and an open bus.
    ///
    /// ```
    /// use vertx_rs::{Vertx, Result, eventbus::RequestAddress};
    /// const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");
    ///
    /// fn register(vertx: &Vertx) -> Result<()> {
    ///     vertx.event_bus().consumer(&DOUBLE)?
    ///         .queue_capacity(16)
    ///         .max_concurrency(2)
    ///         .respond(|value| async move { value * 2 })?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// ```compile_fail,E0277
    /// use vertx_rs::EventLoopContext;
    /// fn register_without_address_type(ctx: &EventLoopContext) {
    ///     let _ = ctx.vertx().event_bus().consumer("numbers");
    /// }
    /// ```
    ///
    /// ```compile_fail,E0599
    /// use vertx_rs::{Result, eventbus::{EventBus, MessageAddress}};
    /// const NEWS: MessageAddress<u32> = MessageAddress::new("news");
    /// fn reply_to_message(bus: &EventBus) -> Result<()> {
    ///     bus.consumer(&NEWS)?.respond(|n| async move { n })?;
    ///     Ok(())
    /// }
    /// ```
    pub fn consumer<A: Address>(&self, address: &A) -> Result<ConsumerBuilder<A::Item>> {
        ConsumerBuilder::new(self, address.binding())
    }

    /// Registers a single-reader mailbox immediately on the current managed Context.
    /// The default capacity is 256. [`Receiver::recv`] yields a [`Message`] or a
    /// [`Request`] according to the address. Dropping the receiver unregisters it.
    /// See [`Self::receiver_with_capacity`] for registration errors.
    pub fn receiver<A: Address>(&self, address: &A) -> Result<Receiver<A::Item>> {
        self.receiver_with_capacity(address, ConsumerOptions::default().queue_capacity())
    }

    /// Like [`Self::receiver`], with an explicit positive mailbox capacity.
    /// Fails for an invalid capacity, a mismatched Context or address protocol,
    /// or if the owning scope or bus is closing.
    pub fn receiver_with_capacity<A: Address>(
        &self,
        address: &A,
        capacity: usize,
    ) -> Result<Receiver<A::Item>> {
        ConsumerOptions::new()
            .with_queue_capacity(capacity)
            .validate()?;
        let ctx = self.registration_context()?;
        let binding = address.binding();
        self.register_consumer(
            &ctx,
            ConsumerTask::Pull,
            binding.name,
            binding.protocol,
            capacity,
            binding.extract,
        )
    }

    /// Registers a one-way handler on the current EventLoop or Worker.
    /// Messages run serially by default. The callback may return a result or a future.
    ///
    /// ```compile_fail,E0277
    /// use vertx_rs::eventbus::{EventBus, MessageAddress};
    /// fn invalid(event_bus: &EventBus) {
    ///     let local = std::rc::Rc::new(42);
    ///     let _ = event_bus.on_message(&MessageAddress::<()>::new("work"), move |_| {
    ///         println!("{local}");
    ///         Ok(())
    ///     });
    /// }
    /// ```
    pub fn on_message<T, Output, Mode>(
        &self,
        address: &MessageAddress<'_, T>,
        callback: impl FnMut(Message<T>) -> Output + Send + 'static,
    ) -> Result<Subscription>
    where
        T: Send + 'static,
        Output: CallbackOutput<(), Mode>,
        Output::Future: Send + 'static,
    {
        self.consumer(address)?.register(callback)
    }

    /// Like [`Self::on_message`], but permits non-Send state on the current EventLoop.
    /// Returns [`VertxError::ContextMismatch`] on a Worker.
    pub fn on_message_local<T, Output, Mode>(
        &self,
        address: &MessageAddress<'_, T>,
        callback: impl FnMut(Message<T>) -> Output + 'static,
    ) -> Result<Subscription>
    where
        T: Send + 'static,
        Output: CallbackOutput<(), Mode>,
        Output::Future: 'static,
    {
        self.consumer(address)?.register_local(callback)
    }

    /// Registers a handler for explicit replies, failures or deferred replies.
    /// Use [`Self::respond`] for automatic replies from a body-only callback.
    pub fn on_request<Q, R, Output, Mode>(
        &self,
        address: &RequestAddress<'_, Q, R>,
        callback: impl FnMut(Request<Q, R>) -> Output + Send + 'static,
    ) -> Result<Subscription>
    where
        Q: Send + 'static,
        R: Send + 'static,
        Output: CallbackOutput<(), Mode>,
        Output::Future: Send + 'static,
    {
        self.consumer(address)?.register(callback)
    }

    /// Like [`Self::on_request`], but permits non-Send state on the current EventLoop.
    /// Returns [`VertxError::ContextMismatch`] on a Worker.
    pub fn on_request_local<Q, R, Output, Mode>(
        &self,
        address: &RequestAddress<'_, Q, R>,
        callback: impl FnMut(Request<Q, R>) -> Output + 'static,
    ) -> Result<Subscription>
    where
        Q: Send + 'static,
        R: Send + 'static,
        Output: CallbackOutput<(), Mode>,
        Output::Future: 'static,
    {
        self.consumer(address)?.register_local(callback)
    }

    /// Registers an asynchronous handler whose output becomes the reply body.
    /// If the requester has left, a late reply is counted and the service continues.
    pub fn respond<Q, R, Fut>(
        &self,
        address: &RequestAddress<'_, Q, R>,
        handler: impl FnMut(Q) -> Fut + Send + 'static,
    ) -> Result<Subscription>
    where
        Q: Send + 'static,
        R: Send + 'static,
        Fut: Future<Output = R> + Send + 'static,
    {
        self.consumer(address)?.respond(handler)
    }

    /// Like [`Self::respond`], but permits non-Send state on the current EventLoop.
    /// Returns [`VertxError::ContextMismatch`] on a Worker.
    pub fn respond_local<Q, R, Fut>(
        &self,
        address: &RequestAddress<'_, Q, R>,
        handler: impl FnMut(Q) -> Fut + 'static,
    ) -> Result<Subscription>
    where
        Q: Send + 'static,
        R: Send + 'static,
        Fut: Future<Output = R> + 'static,
    {
        self.consumer(address)?.respond_local(handler)
    }
}

impl<Q: Send + 'static, R: Send + 'static> ConsumerBuilder<Request<Q, R>> {
    /// Registers a configured automatic reply handler on the creating Context.
    pub fn respond<Fut>(
        self,
        mut handler: impl FnMut(Q) -> Fut + Send + 'static,
    ) -> Result<Subscription>
    where
        Fut: Future<Output = R> + Send + 'static,
    {
        self.register(move |request| automatic(request, &mut handler))
    }

    /// Registers a possibly non-Send automatic reply handler on the creating EventLoop.
    /// Returns [`VertxError::ContextMismatch`] on a Worker.
    pub fn respond_local<Fut>(
        self,
        mut handler: impl FnMut(Q) -> Fut + 'static,
    ) -> Result<Subscription>
    where
        Fut: Future<Output = R> + 'static,
    {
        self.register_local(move |request| automatic(request, &mut handler))
    }
}

fn automatic<Q, R: Send + 'static, F: FnMut(Q) -> Fut, Fut: Future<Output = R>>(
    request: Request<Q, R>,
    handler: &mut F,
) -> impl Future<Output = Result<()>> + use<Q, R, F, Fut> {
    let (body, reply_sender) = request.into_body_and_reply();
    let output = handler(body);
    async move { reply_sender.automatic(output.await) }
}
