use super::ReplyOutcome;
use super::trace::{Incoming, MessageTrace};
use super::{DeliveryOptions, Envelope, Headers, ResponseMessage};
use crate::diagnostics::Diagnostics;
use crate::{Result, VertxError};
use std::any::TypeId;
use std::marker::PhantomData;
use std::sync::Arc;
use tokio::sync::oneshot;

type RequestTypes<Req, Resp> = PhantomData<fn(Req, Resp) -> (Req, Resp)>;

/// An address shared by requesters and consumers, with one request and reply
/// type. Pass it to [`super::EventBus::request`] and [`crate::LocalContext::request_consumer`].
/// Independent declarations are checked at runtime.
///
/// ```
/// use vertx_rs::{eventbus::RequestAddress, Result, Verticle, LocalContext, VertxRuntime};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
///
/// struct LengthService;
///
/// impl Verticle for LengthService {
///     async fn start(&mut self, ctx: &LocalContext) -> Result<()> {
///         ctx.request_consumer(&LENGTH)?.handler(|request| {
///             let length = request.body().len();
///             request.reply(length)
///         })?;
///         Ok(())
///     }
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<()> {
/// let runtime = VertxRuntime::builder().event_loop_threads(1).worker_threads(1).build()?;
/// let vertx = runtime.vertx();
/// vertx.deploy(LengthService).await?;
/// assert_eq!(vertx.event_bus().request(&LENGTH, String::from("rust")).await?, 4);
/// runtime.close().await
/// # }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{eventbus::EventBus, eventbus::RequestAddress};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
///
/// async fn wrong_request(bus: &EventBus) {
///     let _ = bus.request(&LENGTH, 42u32).await;
/// }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{eventbus::EventBus, eventbus::RequestAddress, Result};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
/// async fn wrong_expected_reply(bus: &EventBus) -> Result<()> {
///     let _: String = bus.request(&LENGTH, String::from("rust")).await?;
///     Ok(())
/// }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{LocalContext, eventbus::RequestAddress, Result};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
/// fn wrong_reply(bus: &LocalContext) -> Result<()> {
///     bus.request_consumer(&LENGTH)?.handler(|request| request.reply(String::from("four")))?;
///     Ok(())
/// }
/// ```
///
/// ```compile_fail
/// use vertx_rs::{eventbus::Consumer, LocalContext, eventbus::RequestAddress};
///
/// fn wrong_consumer(bus: &LocalContext, address: &RequestAddress<'_, String, usize>) {
///     let _ = bus.consumer::<Consumer<String>>(address);
/// }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{eventbus::EventBus, eventbus::RequestAddress};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
/// fn publish_to_request_address(bus: &EventBus) {
///     let _ = bus.publish(&LENGTH, String::from("rust"));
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
    message: Envelope<Req>,
    reply: Reply<Resp>,
}

impl<Req, Resp: Send + 'static> Request<Req, Resp> {
    pub(super) fn new(
        message: Envelope<Req>,
        tx: oneshot::Sender<Result<ResponseMessage<Resp>>>,
        trace: MessageTrace,
        diagnostics: Arc<Diagnostics>,
    ) -> Self {
        Self {
            message,
            reply: Reply {
                tx,
                trace,
                diagnostics,
            },
        }
    }

    pub(super) fn take_trace(&mut self) -> Option<Incoming> {
        self.reply.trace.clone().map(Incoming::Shared)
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
        self.reply.reply(response)
    }

    /// Consumes the request and replies with explicit headers.
    pub fn reply_with(self, response: Resp, options: DeliveryOptions) -> Result<()> {
        self.reply.reply_with(response, options)
    }

    /// Consumes the request and sends an application failure.
    pub fn fail(self, code: i32, message: impl Into<String>) -> Result<()> {
        self.reply.fail(code, message)
    }

    /// Extracts the body, headers and reply handle for independent use.
    pub fn into_parts(self) -> (Req, Headers, Reply<Resp>) {
        let (body, headers) = self.message.into_parts();
        (body, headers, self.reply)
    }
}

/// A one-shot typed reply capability that can be moved to another task.
/// Dropping it without replying closes the request's reply channel.
///
/// ```compile_fail,E0382
/// use vertx_rs::eventbus::Reply;
///
/// fn reply_twice(reply: Reply<usize>) {
///     let _ = reply.reply(1);
///     let _ = reply.reply(2);
/// }
/// ```
pub struct Reply<Resp> {
    diagnostics: Arc<Diagnostics>,
    trace: MessageTrace,
    tx: oneshot::Sender<Result<ResponseMessage<Resp>>>,
}

impl<Resp: Send + 'static> Reply<Resp> {
    /// Sends a reply with empty headers. A late reply returns `ReplyClosed`.
    pub fn reply(self, response: Resp) -> Result<()> {
        self.reply_with(response, DeliveryOptions::new())
    }

    /// Sends a reply with explicit headers.
    pub fn reply_with(self, response: Resp, options: DeliveryOptions) -> Result<()> {
        self.complete(Ok(ResponseMessage::new(response, options.into_headers())))
    }

    /// Sends a `RecipientFailure` to the requester.
    pub fn fail(self, code: i32, message: impl Into<String>) -> Result<()> {
        self.complete(Err(VertxError::RecipientFailure {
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

    fn complete(self, reply: Result<ResponseMessage<Resp>>) -> Result<()> {
        self.deliver(reply, false)
    }

    fn deliver(self, reply: Result<ResponseMessage<Resp>>, automatic: bool) -> Result<()> {
        let outcome = if reply.is_ok() {
            ReplyOutcome::Sent
        } else {
            ReplyOutcome::RecipientFailure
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
