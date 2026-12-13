//! Typed registration on the current Context of the bus owner.
use super::envelope::Extract;
use super::queue::ConsumerTask;
use super::{
    ConsumerBuilder, ConsumerOptions, EventBus, Message, MessageAddress, Receiver, Request,
    RequestAddress, Subscription,
};
use crate::context::Context;
use crate::{CallbackOutput, Result, VertxError};
use std::any::TypeId;
use std::sync::Arc;

impl EventBus {
    pub(super) fn registration_context(&self) -> Result<Context> {
        let ctx = Context::current()
            .filter(|ctx| Arc::ptr_eq(self.router(), ctx.instance_event_bus().router()))
            .ok_or(VertxError::ContextMismatch)?;
        ctx.check_current()?;
        Ok(ctx)
    }

    /// Configures a one-way consumer with a mailbox capacity of 256.
    /// Call `register` on this same Context when ready to receive messages.
    ///
    /// ```compile_fail,E0308
    /// use vertx_rs::EventLoopContext;
    /// fn register_without_address_type(ctx: &EventLoopContext) {
    ///     let _ = ctx.vertx().event_bus().consumer("numbers");
    /// }
    /// ```
    pub fn consumer<T: Send + 'static>(
        &self,
        address: &MessageAddress<'_, T>,
    ) -> Result<ConsumerBuilder<Message<T>>> {
        ConsumerBuilder::new(
            self,
            address.address(),
            address.protocol(),
            Message::take_trace,
        )
    }

    /// Configures a request consumer with a mailbox capacity of 256.
    ///
    /// ```
    /// use vertx_rs::{Vertx, Result, eventbus::RequestAddress};
    /// const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");
    ///
    /// fn register(vertx: &Vertx) -> Result<()> {
    ///     vertx.event_bus().request_consumer(&DOUBLE)?
    ///         .queue_capacity(16)
    ///         .max_concurrency(2)
    ///         .respond(|value| async move { value * 2 })?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// Call `register` or `respond` on this same Context when ready to receive messages.
    ///
    /// ```compile_fail,E0308
    /// use vertx_rs::{EventLoopContext, eventbus::MessageAddress};
    /// const NEWS: MessageAddress<u32> = MessageAddress::new("news");
    /// fn wrong_consumer(ctx: &EventLoopContext) {
    ///     let _ = ctx.vertx().event_bus().request_consumer(&NEWS);
    /// }
    /// ```
    pub fn request_consumer<Req, Resp>(
        &self,
        address: &RequestAddress<'_, Req, Resp>,
    ) -> Result<ConsumerBuilder<Request<Req, Resp>>>
    where
        Req: Send + 'static,
        Resp: Send + 'static,
    {
        ConsumerBuilder::new(
            self,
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
        let ctx = self.registration_context()?;
        self.register_consumer(
            &ctx,
            ConsumerTask::Pull,
            address,
            protocol,
            capacity,
            extract,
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
        self.request_consumer(address)?.register(callback)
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
        self.request_consumer(address)?.register_local(callback)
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
        self.request_consumer(address)?.respond(handler)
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
        self.request_consumer(address)?.respond_local(handler)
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
