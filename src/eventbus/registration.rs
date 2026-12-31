//! Typed registration on the current Context of the bus owner.
use super::{Address, ConsumerBuilder, EventBus};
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

    /// Configures a subscription for a message or request address.
    ///
    /// On the creating Context, call [`ConsumerBuilder::register`] for callbacks or
    /// [`ConsumerBuilder::receiver`] for manual reads. Each mailbox defaults to
    /// 256 messages, with no limit on overlapping handler Futures.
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
        ConsumerBuilder::new(self, address)
    }
}
