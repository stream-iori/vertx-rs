//! Local typed messaging with bounded consumer queues.

mod bus;
mod codec;
mod consumer;
mod delivery;
mod envelope;
mod message_address;
mod message_processing;
mod options;
mod queue;
mod request;
mod route;
mod transform;

pub use bus::EventBus;
pub use codec::{
    BytesCodec, Codec, DefaultCodec, RequestAdapter, RequestAdapterBuilder, U32BeCodec, Utf8Codec,
};
pub use consumer::{Consumer, Processor, Subscription};
pub use delivery::PublishReport;
pub use envelope::{Envelope, ResponseMessage};
pub use message_address::MessageAddress;
pub use options::{ConsumerOptions, DeliveryOptions, Headers, RequestOptions};
pub use request::{RequestAddress, RequestMessage, TypedReplyHandle};
pub(crate) use route::SubscriptionRegistration;
pub use transform::{Identity, LocalTransform};
