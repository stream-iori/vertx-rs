use std::marker::PhantomData;

/// A fixed EventBus address shared by senders, publishers and consumers of `T`.
/// Live conflicts with an independently declared address are checked by the bus.
/// Pass the address to methods such as [`crate::EventBus::consumer`] and
/// [`crate::EventBus::send`].
/// Use [`crate::RequestAddress`] to share a request and reply type.
///
/// ```
/// use vertx_rs::{EventBus, MessageAddress, Result};
///
/// const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
///
/// async fn heartbeat(bus: &EventBus) -> Result<()> {
///     let mut inbox = bus.consumer(&HEARTBEAT)?;
///     bus.publish(&HEARTBEAT, 1)?;
///     assert_eq!(*inbox.recv().await?.unwrap().body(), 1);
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
pub struct MessageAddress<T> {
    address: &'static str,
    message_type: PhantomData<fn(T) -> T>,
}

impl<T: Send + 'static> MessageAddress<T> {
    /// Declares an address without registering a consumer.
    pub const fn new(address: &'static str) -> Self {
        Self {
            address,
            message_type: PhantomData,
        }
    }

    /// Returns the declared address.
    pub fn address(&self) -> &'static str {
        self.address
    }
}
