//! Local typed messaging with bounded consumer queues.

mod bus;
mod consumer;
mod delivery;
mod envelope;
mod message_address;
mod message_processing;
mod options;
mod queue;
mod request;
mod route;
mod sink;
mod target;

pub use bus::EventBus;
pub use consumer::{Consumer, Subscription};
pub use delivery::PublishReport;
pub use envelope::{Envelope, Response};
pub use message_address::MessageAddress;
pub use options::{ConsumerOptions, DeliveryOptions, Headers, RequestOptions};
pub use request::{IncomingRequest, RequestAddress, RequestConsumer, TypedReplyHandle};
pub(crate) use route::SubscriptionRegistration;
pub use sink::MessageSink;
pub use target::ConsumerTarget;
