//! Local typed messaging with bounded consumer queues.

pub use crate::callback::CallbackOutput;
mod address;
mod budget;
mod bus;
mod consumer;
mod delivery;
mod envelope;
mod message_processing;
mod observation;
mod options;
mod queue;
mod receiver;
mod registration;
mod request;
mod route;
mod trace;

pub use address::{Address, MessageAddress, RequestAddress};
pub use bus::EventBus;
pub use consumer::{ConsumerBuilder, Subscription};
pub use delivery::{PublishReport, SendPermit, Sender, TrySendError};
pub use envelope::{Message, Response};
pub use observation::{
    MessageObservation, MessageObservationMode, MessageObservationReceiver, MessageStage,
    ReplyOutcome,
};
pub use options::{ConsumerOptions, DeliveryOptions, Headers, RequestOptions};
pub use receiver::{MessageTraceContext, Receiver};
pub use request::{ReplySender, Request, Requester};
pub(crate) use route::SubscriptionRegistration;
