use std::any::TypeId;
use std::marker::PhantomData;

/// An EventBus address shared by senders, publishers and consumers of `T`.
/// Live conflicts with an independently declared address are checked by the bus.
/// Pass the address to methods such as `ctx.vertx().event_bus().on_message` and
/// [`super::EventBus::send`].
/// Use [`super::RequestAddress`] to share a request and reply type.
///
/// ```
/// use vertx_rs::{eventbus::MessageAddress, Result, EventLoopContext};
///
/// const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
///
/// fn subscribe(ctx: &EventLoopContext) -> Result<()> {
///     ctx.vertx().event_bus().on_message(&HEARTBEAT, |message| {
///         println!("heartbeat {}", message.into_body());
///         Ok(())
///     })?;
///     Ok(())
/// }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{eventbus::EventBus, eventbus::MessageAddress};
///
/// const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
/// fn wrong_type(event_bus: &EventBus) {
///     let _ = event_bus.publish(&HEARTBEAT, String::from("1"));
/// }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{eventbus::EventBus, eventbus::MessageAddress, Result};
///
/// const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
/// async fn request_from_message_address(event_bus: &EventBus) {
///     let _: Result<u32> = event_bus.request(&HEARTBEAT, 1).await;
/// }
/// ```
pub struct MessageAddress<'a, T> {
    address: &'a str,
    message_type: PhantomData<fn(T) -> T>,
}

impl<'a, T: Send + 'static> MessageAddress<'a, T> {
    /// Declares an address from a string literal or a borrowed runtime name.
    pub const fn new(address: &'a str) -> Self {
        Self {
            address,
            message_type: PhantomData,
        }
    }
    pub(super) fn protocol(&self) -> TypeId {
        TypeId::of::<MessageAddress<'static, T>>()
    }

    /// Returns the declared address.
    pub fn address(&self) -> &'a str {
        self.address
    }
}
