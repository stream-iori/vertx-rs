use super::ReplyOutcome;
use super::trace::{Incoming, MessageTrace};
use super::{DeliveryOptions, EventBus, Headers, Message, RequestOptions, Response};
use crate::diagnostics::Diagnostics;
use crate::{Result, VertxError};
use std::any::TypeId;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

type RequestTypes<Req, Resp> = PhantomData<fn(Req, Resp) -> (Req, Resp)>;

/// An address shared by requesters and consumers, with one request and reply
/// type. Pass it to [`super::EventBus::request`] and `ctx.vertx().event_bus().on_request`.
/// Independent declarations are checked at runtime.
///
/// ```
/// use vertx_rs::{eventbus::RequestAddress, Result, Verticle, EventLoopContext, Vertx};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
///
/// struct LengthService;
///
/// impl Verticle for LengthService {
///     async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
///         ctx.vertx().event_bus().on_request(&LENGTH, |request| {
///             let length = request.body().len();
///             request.reply(length)
///         })?;
///         Ok(())
///     }
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<()> {
/// let vertx = Vertx::builder().event_loop_threads(1).worker_threads(1).build()?;
/// let result = async {
///     vertx.deploy(LengthService).await?;
///     vertx.event_bus().request(&LENGTH, String::from("rust")).await
/// }.await;
/// let closed = vertx.close().await;
/// assert_eq!(result?, 4);
/// closed
/// # }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{eventbus::EventBus, eventbus::RequestAddress};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
///
/// async fn wrong_request(event_bus: &EventBus) {
///     let _ = event_bus.request(&LENGTH, 42u32).await;
/// }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{eventbus::EventBus, eventbus::RequestAddress, Result};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
/// async fn wrong_expected_reply(event_bus: &EventBus) -> Result<()> {
///     let _: String = event_bus.request(&LENGTH, String::from("rust")).await?;
///     Ok(())
/// }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{EventLoopContext, eventbus::RequestAddress, Result};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
/// fn wrong_reply(ctx: &EventLoopContext) -> Result<()> {
///     ctx.vertx().event_bus().on_request(&LENGTH, |request| request.reply(String::from("four")))?;
///     Ok(())
/// }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{EventLoopContext, eventbus::RequestAddress};
///
/// fn wrong_consumer(ctx: &EventLoopContext, address: &RequestAddress<'_, String, usize>) {
///     let _ = ctx.vertx().event_bus().on_message(address, |_| Ok(()));
/// }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{eventbus::EventBus, eventbus::RequestAddress};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
/// fn publish_to_request_address(event_bus: &EventBus) {
///     let _ = event_bus.publish(&LENGTH, String::from("rust"));
/// }
/// ```
pub struct RequestAddress<'a, Req, Resp> {
    address: &'a str,
    types: RequestTypes<Req, Resp>,
}

impl<'a, Req: Send + 'static, Resp: Send + 'static> RequestAddress<'a, Req, Resp> {
    /// Declares an address from a string literal or a borrowed runtime name.
    pub const fn new(address: &'a str) -> Self {
        Self {
            address,
            types: PhantomData,
        }
    }
    pub(super) fn protocol(&self) -> TypeId {
        TypeId::of::<RequestAddress<'static, Req, Resp>>()
    }

    /// Returns the configured address.
    pub fn address(&self) -> &'a str {
        self.address
    }
}

/// Reusable typed destination with owned address and per-request defaults.
/// Every call selects a current consumer and starts a new timeout.
#[must_use = "use request or request_full to send a request"]
pub struct Requester<Req, Resp> {
    event_bus: EventBus,
    address: Arc<str>,
    options: RequestOptions,
    types: RequestTypes<Req, Resp>,
}

impl EventBus {
    /// Binds an address with a 30-second timeout and empty headers.
    /// A subscription is only required when sending.
    pub fn requester<Req: Send + 'static, Resp: Send + 'static>(
        &self,
        address: &RequestAddress<'_, Req, Resp>,
    ) -> Requester<Req, Resp> {
        Requester {
            event_bus: self.clone(),
            address: address.address().into(),
            options: RequestOptions::new(),
            types: PhantomData,
        }
    }
}

impl<Req, Resp> Clone for Requester<Req, Resp> {
    fn clone(&self) -> Self {
        Self {
            event_bus: self.event_bus.clone(),
            address: self.address.clone(),
            options: self.options.clone(),
            types: PhantomData,
        }
    }
}

impl<Req: Send + 'static, Resp: Send + 'static> Requester<Req, Resp> {
    /// Returns the configured address.
    pub fn address(&self) -> &str {
        &self.address
    }

    /// Replaces the time budget for admission and reply together.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.options = self.options.with_timeout(timeout);
        self
    }

    /// Appends a header, retaining earlier values for the same key.
    pub fn with_header(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.options = self.options.with_header(key, value);
        self
    }

    /// Replaces all headers.
    pub fn with_headers(mut self, headers: impl Into<Headers>) -> Self {
        self.options = self.options.with_headers(headers);
        self
    }

    /// Replaces all request defaults, including headers and timeout.
    pub fn with_options(mut self, options: RequestOptions) -> Self {
        self.options = options;
        self
    }

    /// Requests a typed response body using the configured defaults.
    pub async fn request(&self, body: Req) -> Result<Resp> {
        Ok(self.request_full(body).await?.into_body())
    }

    /// Requests a response including its headers.
    pub async fn request_full(&self, body: Req) -> Result<Response<Resp>> {
        self.event_bus
            .request_full_with_options(
                &RequestAddress::new(&self.address),
                body,
                self.options.clone(),
            )
            .await
    }
}

/// An incoming typed request with a one-shot reply of type `Resp`.
///
/// ```compile_fail,E0308
/// use vertx_rs::eventbus::Request;
///
/// fn wrong_reply(request: Request<String, usize>) {
///     let _ = request.reply(String::from("wrong type"));
/// }
/// ```
pub struct Request<Req, Resp> {
    message: Message<Req>,
    reply_sender: ReplySender<Resp>,
}

impl<Req, Resp: Send + 'static> Request<Req, Resp> {
    pub(super) fn new(
        message: Message<Req>,
        tx: oneshot::Sender<Result<Response<Resp>>>,
        trace: MessageTrace,
        diagnostics: Arc<Diagnostics>,
    ) -> Self {
        Self {
            message,
            reply_sender: ReplySender {
                tx,
                trace,
                diagnostics,
            },
        }
    }

    pub(super) fn take_trace(&mut self) -> Option<Incoming> {
        self.reply_sender.trace.clone().map(Incoming::Shared)
    }

    /// Borrows the request body.
    pub fn body(&self) -> &Req {
        self.message.body()
    }

    /// Returns the request headers.
    pub fn headers(&self) -> &Headers {
        self.message.headers()
    }

    /// Consumes the request and replies with the declared response type.
    pub fn reply(self, response: Resp) -> Result<()> {
        self.reply_sender.send(response)
    }

    /// Consumes the request and replies with explicit headers.
    pub fn reply_with_options(self, response: Resp, options: DeliveryOptions) -> Result<()> {
        self.reply_sender.send_with_options(response, options)
    }

    /// Consumes the request and sends an application failure.
    pub fn fail(self, code: i32, message: impl Into<String>) -> Result<()> {
        self.reply_sender.fail(code, message)
    }

    /// Keeps only the one-shot reply handle.
    pub fn into_reply_sender(self) -> ReplySender<Resp> {
        self.reply_sender
    }

    /// Extracts the body and reply handle, discarding headers.
    pub fn into_body_and_reply(self) -> (Req, ReplySender<Resp>) {
        (self.message.into_body(), self.reply_sender)
    }

    /// Extracts the body, headers and reply handle for independent use.
    pub fn into_parts(self) -> (Req, Headers, ReplySender<Resp>) {
        let (body, headers) = self.message.into_parts();
        (body, headers, self.reply_sender)
    }
}

/// A one-shot typed reply capability that can be moved to another task.
/// Dropping it without replying closes the request's reply channel.
///
/// ```compile_fail,E0382
/// use vertx_rs::eventbus::ReplySender;
///
/// fn reply_twice(reply_sender: ReplySender<usize>) {
///     let _ = reply_sender.send(1);
///     let _ = reply_sender.send(2);
/// }
/// ```
pub struct ReplySender<Resp> {
    diagnostics: Arc<Diagnostics>,
    trace: MessageTrace,
    tx: oneshot::Sender<Result<Response<Resp>>>,
}

impl<Resp: Send + 'static> ReplySender<Resp> {
    /// Reports whether the requester has stopped waiting. A subsequent send can still race cancellation.
    pub fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }

    /// Waits for the requester to time out or drop its future. This wait is cancellation safe.
    pub async fn closed(&mut self) {
        self.tx.closed().await
    }

    /// Sends a reply with empty headers. A late reply returns `ReplyClosed`.
    pub fn send(self, response: Resp) -> Result<()> {
        self.send_with_options(response, DeliveryOptions::new())
    }

    /// Sends a reply with explicit headers.
    pub fn send_with_options(self, response: Resp, options: DeliveryOptions) -> Result<()> {
        self.complete(Ok(Response::new(response, options.into_headers())))
    }

    /// Sends a `RequestRejected` to the requester.
    pub fn fail(self, code: i32, message: impl Into<String>) -> Result<()> {
        self.complete(Err(VertxError::RequestRejected {
            code,
            message: message.into(),
        }))
    }

    pub(super) fn automatic(self, response: Resp) -> Result<()> {
        match self.deliver(Ok(response.into()), true) {
            Err(VertxError::ReplyClosed) => Ok(()),
            result => result,
        }
    }

    fn complete(self, reply: Result<Response<Resp>>) -> Result<()> {
        self.deliver(reply, false)
    }

    fn deliver(self, reply: Result<Response<Resp>>, automatic: bool) -> Result<()> {
        let outcome = if reply.is_ok() {
            ReplyOutcome::Sent
        } else {
            ReplyOutcome::RequestRejected
        };
        let result = self.tx.send(reply).map_err(|_| VertxError::ReplyClosed);
        if result.is_err() {
            self.diagnostics.late_reply(automatic);
        }
        if let Some(trace) = self.trace {
            trace.reply(if result.is_ok() {
                outcome
            } else {
                ReplyOutcome::Closed
            });
        }
        result
    }
}
