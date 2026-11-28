use super::{Consumer, ConsumerOptions, DeliveryOptions, EventBus, MessageSink};
use crate::Result;
use std::marker::PhantomData;

/// A fixed EventBus address shared by senders, publishers and consumers of `T`.
/// Live conflicts with an independently declared address are checked by the bus.
/// Use [`crate::RequestAddress`] to share a request and reply type.
///
/// ```
/// use vertx_rs::{EventBus, MessageAddress, Result};
///
/// const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
///
/// async fn heartbeat(bus: &EventBus) -> Result<()> {
///     let mut inbox = HEARTBEAT.consumer(bus)?;
///     HEARTBEAT.publish(bus, 1)?;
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
///     let _ = HEARTBEAT.publish(bus, String::from("1"));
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

    /// Registers a consumer with the default queue capacity.
    pub fn consumer(&self, bus: &EventBus) -> Result<Consumer<T>> {
        bus.consumer(self.address)
    }

    /// Registers a consumer with an explicit queue capacity.
    pub fn consumer_with(&self, bus: &EventBus, options: ConsumerOptions) -> Result<Consumer<T>> {
        bus.consumer_with(self.address, options)
    }

    /// Sends to one consumer, waiting for queue space.
    pub async fn send(&self, bus: &EventBus, body: T) -> Result<()> {
        bus.send(self.address, body).await
    }

    /// Waits for queue space and sends with the specified headers.
    pub async fn send_with(&self, bus: &EventBus, body: T, options: DeliveryOptions) -> Result<()> {
        bus.send_with(self.address, body, options).await
    }

    /// Attempts to send to one consumer without waiting for queue space.
    pub fn try_send(&self, bus: &EventBus, body: T) -> Result<()> {
        bus.try_send(self.address, body)
    }

    /// Attempts to send without waiting, with the specified headers.
    pub fn try_send_with(&self, bus: &EventBus, body: T, options: DeliveryOptions) -> Result<()> {
        bus.try_send_with(self.address, body, options)
    }

    /// Broadcasts to subscribers with available queue space.
    pub fn publish(&self, bus: &EventBus, body: T) -> Result<()>
    where
        T: Clone,
    {
        bus.publish(self.address, body)
    }

    /// Broadcasts with the specified headers. Full queues skip this delivery.
    pub fn publish_with(&self, bus: &EventBus, body: T, options: DeliveryOptions) -> Result<()>
    where
        T: Clone,
    {
        bus.publish_with(self.address, body, options)
    }

    /// Creates a sink that sends to one consumer per item.
    pub fn sink(&self, bus: &EventBus) -> Result<MessageSink<T>> {
        bus.sink(self.address)
    }

    /// Creates a sink with fixed headers for every item.
    pub fn sink_with(&self, bus: &EventBus, options: DeliveryOptions) -> Result<MessageSink<T>> {
        bus.sink_with(self.address, options)
    }
}
