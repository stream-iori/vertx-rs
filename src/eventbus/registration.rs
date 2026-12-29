//! Typed registration on the current Context of the bus owner.
use super::queue::ConsumerTask;
use super::{
    Address, ConsumerBuilder, ConsumerOptions, EventBus, EventLoopBus, EventLoopConsumerBuilder,
    Receiver,
};
use crate::context::Context;
use crate::{Result, VertxError};
use std::sync::Arc;

impl EventBus {
    pub(super) fn registration_context(&self) -> Result<Context> {
        let ctx = Context::current()
            .filter(|ctx| Arc::ptr_eq(self.router(), ctx.instance_event_bus().router()))
            .ok_or(VertxError::ContextMismatch)?;
        ctx.check_current()?;
        Ok(ctx)
    }

    /// Configures a callback for a message or request address.
    ///
    /// Call [`ConsumerBuilder::register`] on the creating Context to activate
    /// the subscription. By default, each
    /// subscription can queue 256 messages with no limit on overlapping handler Futures.
    /// Creating the builder requires a managed Context of this instance and an open bus.
    ///
    /// ```
    /// use vertx_rs::{Result, eventbus::{EventBus, RequestAddress}};
    /// const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");
    ///
    /// fn register(event_bus: &EventBus) -> Result<()> {
    ///     event_bus.consumer(&DOUBLE)?.register(|request| {
    ///         let doubled = request.body() * 2;
    ///         request.reply(doubled)
    ///     })?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// ```compile_fail,E0277
    /// use vertx_rs::EventLoopContext;
    /// fn register_without_address_type(ctx: &EventLoopContext) {
    ///     let _ = ctx.event_bus().consumer("numbers");
    /// }
    /// ```
    pub fn consumer<A: Address>(&self, address: &A) -> Result<ConsumerBuilder<A::Item>> {
        let ctx = self.registration_context()?;
        ConsumerBuilder::new(self, ctx.id(), address)
    }

    /// Registers a single-reader mailbox immediately on the current managed Context.
    /// The default capacity is 256. [`Receiver::recv`] yields a [`Message`](super::Message)
    /// or a [`Request`](super::Request) according to the address. Dropping the receiver
    /// unregisters it. See [`Self::register_receiver_with_capacity`] for registration errors.
    pub fn register_receiver<A: Address>(&self, address: &A) -> Result<Receiver<A::Item>> {
        self.register_receiver_with_capacity(address, ConsumerOptions::default().queue_capacity())
    }

    /// Like [`Self::register_receiver`], with an explicit positive mailbox capacity.
    /// Fails for an invalid capacity, a mismatched Context or address protocol,
    /// or if the owning scope or bus is closing.
    pub fn register_receiver_with_capacity<A: Address>(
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
        )
    }
}

impl EventLoopBus {
    /// Configures a callback on the calling EventLoop of this instance.
    /// Returns [`VertxError::ContextMismatch`] on a Worker, outside a managed
    /// Context or on a different instance. A closed bus rejects new builders.
    /// Call [`EventLoopConsumerBuilder::register`] on the same Context to activate it.
    pub fn consumer<A: Address>(&self, address: &A) -> Result<EventLoopConsumerBuilder<A::Item>> {
        let ctx = self.registration_context()?;
        ctx.ensure_current_event_loop_context()?;
        ConsumerBuilder::new(self, ctx.id(), address).map(EventLoopConsumerBuilder)
    }
}
