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
pub use consumer::Consumer;
pub use delivery::PublishReport;
pub use envelope::{Envelope, ReplyHandle, Response};
pub use message_address::MessageAddress;
pub use message_processing::MessageProcessing;
pub use options::{ConsumerOptions, DeliveryOptions, Headers, RequestOptions};
pub use request::{IncomingRequest, RequestAddress, RequestConsumer, TypedReplyHandle};
pub(crate) use route::SubscriptionRegistration;
pub use sink::MessageSink;
pub use target::{MessageTarget, RequestTarget};
