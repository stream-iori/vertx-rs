use super::{Identity, LocalTransform};
use std::any::TypeId;
use std::marker::PhantomData;

type MessageTypes<T, In> = PhantomData<fn(T, In) -> (T, In)>;

/// An EventBus address shared by senders, publishers and consumers of `T`.
/// Live conflicts with an independently declared address are checked by the bus.
/// Pass the address to methods such as [`crate::EventBus::consumer`] and
/// [`crate::EventBus::send`].
/// Use [`crate::RequestAddress`] to share a request and reply type.
///
/// ```
/// use vertx_rs::{MessageAddress, Result, Vertx};
///
/// const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
///
/// fn subscribe(vertx: &Vertx) -> Result<()> {
///     vertx.event_bus().consumer(&HEARTBEAT)?.handler(|message| {
///         println!("heartbeat {}", message.into_body());
///         Ok(())
///     })?;
///     Ok(())
/// }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{EventBus, MessageAddress};
///
/// const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
/// fn wrong_type(bus: &EventBus) {
///     let _ = bus.publish(&HEARTBEAT, String::from("1"));
/// }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{EventBus, MessageAddress, Result};
///
/// const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
/// async fn request_from_message_address(bus: &EventBus) {
///     let _: Result<u32> = bus.request(&HEARTBEAT, 1).await;
/// }
/// ```
pub struct MessageAddress<'a, T, In = Identity<T>> {
    address: &'a str,
    message_type: MessageTypes<T, In>,
}

impl<'a, T: Send + 'static> MessageAddress<'a, T> {
    /// Declares an address from a string literal or a borrowed runtime name.
    pub const fn new(address: &'a str) -> Self {
        Self {
            address,
            message_type: PhantomData,
        }
    }
}

impl<'a, T: Send + 'static, In: LocalTransform<Output = T>> MessageAddress<'a, T, In> {
    /// Selects an owned-value transform from the sender's type to `T`.
    pub const fn with_transform<X: LocalTransform<Output = T>>(self) -> MessageAddress<'a, T, X> {
        MessageAddress {
            address: self.address,
            message_type: PhantomData,
        }
    }

    pub(super) fn protocol(&self) -> TypeId {
        TypeId::of::<MessageAddress<'static, T, In>>()
    }

    /// Returns the declared address.
    pub fn address(&self) -> &'a str {
        self.address
    }
}
