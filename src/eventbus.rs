//! Typed, in-process messaging with bounded consumer queues.
//!
//! Get the shared [`EventBus`] from [`Vertx::event_bus`](crate::Vertx::event_bus).
//! Send from any thread. Register on a managed Context of the same instance.
//!
//! | Address | Send | Register a callback |
//! |---|---|---|
//! | [`MessageAddress`] | [`send`](EventBus::send) to one or [`publish`](EventBus::publish) to all | [`on_message`](EventBus::on_message) receives a [`Message`] |
//! | [`RequestAddress`] | [`request`](EventBus::request) waits for a reply | [`respond`](EventBus::respond) returns a body or [`on_request`](EventBus::on_request) handles a [`Request`] explicitly |
//!
//! # Receiving
//!
//! - Direct callbacks return a [`Subscription`]. Dropping it leaves the callback running.
//!   Call [`Subscription::unsubscribe`] to remove the route and wait for cleanup.
//! - [`EventBus::consumer`] returns a [`ConsumerBuilder`] for capacity, concurrency
//!   and EventLoop-local callbacks. Register on the creating Context to activate it.
//! - [`EventBus::receiver`] and [`EventBus::receiver_with_capacity`] register a
//!   [`Receiver`] immediately for manual reads. Dropping it removes the route.
//!   Both address types select the received [`Address::Item`] at compile time.
//!
//! # Reusing a destination
//!
//! Use [`EventBus::sender`] for repeated sends and [`EventBus::requester`] for
//! repeated requests. Both own the address and can carry default headers.
//! [`Sender::send`] waits for space. [`Sender::try_send`] returns the body on failure.
//! [`Requester::with_timeout`] limits queue admission and reply together.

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
pub use delivery::{PublishReport, Sender, TrySendError};
pub use envelope::{Message, Response};
pub use observation::{
    MessageObservation, MessageObservationMode, MessageObservationReceiver, MessageStage,
    ReplyOutcome,
};
pub use options::{ConsumerOptions, DeliveryOptions, Headers, RequestOptions};
pub use receiver::{MessageTraceContext, Receiver};
pub use request::{ReplySender, Request, Requester};
pub(crate) use route::SubscriptionRegistration;
