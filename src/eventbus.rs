//! Typed, in-process messaging with bounded consumer queues.
//!
//! Get the shared [`EventBus`] from [`EventLoopContext::event_bus`](crate::EventLoopContext::event_bus),
//! [`WorkerContext::event_bus`](crate::WorkerContext::event_bus) or [`Vertx::event_bus`](crate::Vertx::event_bus).
//! Send from any thread. Register on a managed Context of the same instance.
//!
//! | Address | Send | Received item |
//! |---|---|---|
//! | [`MessageAddress`] | [`send`](EventBus::send) to one or [`publish`](EventBus::publish) to all | [`Message`] |
//! | [`RequestAddress`] | [`request`](EventBus::request) waits for a reply | [`Request`] with [`reply`](Request::reply) and [`fail`](Request::fail) |
//!
//! # Receiving
//!
//! - Call [`EventBus::consumer`] or [`EventLoopBus::consumer`], then `register` on the same
//!   Context. Only the EventLoop handle accepts non-Send callbacks and futures.
//!   Dropping the returned
//!   [`Subscription`] leaves the callback running. Call [`Subscription::unsubscribe`]
//!   to remove the route and wait for cleanup.
//! - [`EventBus::register_receiver`] and [`EventBus::register_receiver_with_capacity`] register a
//!   [`Receiver`] immediately for manual reads. Dropping it removes the route.
//!   Both address types select the received [`Address::Item`] at compile time.
//!
//! Handlers use the receiving task's tracing context. Messages do not carry
//! the sender's span or subscriber. Use application headers for correlation.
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
mod options;
mod queue;
mod receiver;
mod registration;
mod request;
mod route;

pub use address::{Address, MessageAddress, RequestAddress};
pub use bus::{EventBus, EventLoopBus};
pub use consumer::{ConsumerBuilder, EventLoopConsumerBuilder, Subscription};
pub use delivery::{PublishReport, Sender, TrySendError};
pub use envelope::{Message, Response};
pub use options::{ConsumerOptions, DeliveryOptions, Headers, RequestOptions};
pub use receiver::Receiver;
pub use request::{ReplySender, Request, Requester};
pub(crate) use route::SubscriptionRegistration;
