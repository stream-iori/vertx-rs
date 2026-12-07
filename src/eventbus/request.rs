use super::envelope::MessageTrace;
use super::{DeliveryOptions, Envelope, Headers, Identity, LocalTransform, ResponseMessage};
use crate::{Result, VertxError};
use std::any::TypeId;
use std::marker::PhantomData;
use tokio::sync::oneshot;

type RequestTypes<Req, Resp, In, Out> = PhantomData<fn(Req, Resp, In, Out) -> (Req, Resp, In, Out)>;

/// An address shared by requesters and consumers, with one request and reply
/// type. Pass it to [`super::EventBus::request`] and [`super::EventBus::request_consumer`].
/// Independent declarations are checked at runtime.
///
/// ```
/// use vertx_rs::{RequestAddress, Result, Verticle, Vertx};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
///
/// struct LengthService;
///
/// impl Verticle for LengthService {
///     async fn start(&mut self, vertx: &Vertx) -> Result<()> {
///         let bus = vertx.event_bus();
///         bus.request_consumer(&LENGTH)?.handler(|request| {
///             Ok(request.body().len().into())
///         })?;
///         Ok(())
///     }
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<()> {
/// let vertx = Vertx::builder().event_loop_threads(1).worker_threads(1).build()?;
/// vertx.deploy(LengthService).await?;
/// assert_eq!(vertx.event_bus().request(&LENGTH, String::from("rust")).await?, 4);
/// vertx.close().await
/// # }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{EventBus, RequestAddress};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
///
/// async fn wrong_request(bus: &EventBus) {
///     let _ = bus.request(&LENGTH, 42u32).await;
/// }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{EventBus, RequestAddress, Result};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
/// async fn wrong_expected_reply(bus: &EventBus) -> Result<()> {
///     let _: String = bus.request(&LENGTH, String::from("rust")).await?;
///     Ok(())
/// }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{EventBus, RequestAddress, Result};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
/// fn wrong_reply(bus: &EventBus) -> Result<()> {
///     bus.request_consumer(&LENGTH)?.handler(|_| Ok(String::from("four").into()))?;
///     Ok(())
/// }
/// ```
///
/// ```compile_fail
/// use vertx_rs::{Consumer, EventBus, RequestAddress};
///
/// fn wrong_consumer(bus: &EventBus, address: &RequestAddress<'_, String, usize>) {
///     let _ = bus.consumer::<Consumer<String>>(address);
/// }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{EventBus, RequestAddress};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
/// fn publish_to_request_address(bus: &EventBus) {
///     let _ = bus.publish(&LENGTH, String::from("rust"));
/// }
/// ```
pub struct RequestAddress<'a, Req, Resp, In = Identity<Req>, Out = Identity<Resp>> {
    address: &'a str,
    types: RequestTypes<Req, Resp, In, Out>,
}

impl<'a, Req: Send + 'static, Resp: Send + 'static> RequestAddress<'a, Req, Resp> {
    /// Declares an address from a string literal or a borrowed runtime name.
    pub const fn new(address: &'a str) -> Self {
        Self {
            address,
            types: PhantomData,
        }
    }
}

impl<'a, Req, Resp, In, Out> RequestAddress<'a, Req, Resp, In, Out>
where
    Req: Send + 'static,
    Resp: Send + 'static,
    In: LocalTransform<Output = Req>,
    Out: LocalTransform<Input = Resp>,
{
    /// Selects a transform from the caller's request type to the handler's body.
    pub const fn with_request_transform<X: LocalTransform<Output = Req>>(
        self,
    ) -> RequestAddress<'a, Req, Resp, X, Out> {
        RequestAddress {
            address: self.address,
            types: PhantomData,
        }
    }

    /// Selects a transform from the handler's reply to the caller's response type.
    pub const fn with_reply_transform<X: LocalTransform<Input = Resp>>(
        self,
    ) -> RequestAddress<'a, Req, Resp, In, X> {
        RequestAddress {
            address: self.address,
            types: PhantomData,
        }
    }

    pub(super) fn protocol(&self) -> TypeId {
        TypeId::of::<RequestAddress<'static, Req, Resp, In, Out>>()
    }

    /// Returns the configured address.
    pub fn address(&self) -> &'a str {
        self.address
    }
}

/// An incoming typed request with a one-shot reply of type `Resp`.
///
/// ```compile_fail,E0308
/// use vertx_rs::RequestMessage;
///
/// fn wrong_reply(request: RequestMessage<String, usize>) {
///     let _ = request.reply(String::from("wrong type"));
/// }
/// ```
pub struct RequestMessage<Req, Resp> {
    message: Envelope<Req>,
    reply: TypedReplyHandle<Resp>,
}

impl<Req, Resp: Send + 'static> RequestMessage<Req, Resp> {
    pub(super) fn new(
        message: Envelope<Req>,
        tx: oneshot::Sender<Result<ResponseMessage<Resp>>>,
        trace: MessageTrace,
    ) -> Self {
        Self {
            message,
            reply: TypedReplyHandle { tx, trace },
        }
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

    pub(super) fn into_envelope_and_reply(self) -> (Envelope<Req>, TypedReplyHandle<Resp>) {
        (self.message, self.reply)
    }

    /// Extracts the body, headers and reply handle for independent use.
    pub fn into_parts(self) -> (Req, Headers, TypedReplyHandle<Resp>) {
        let (body, headers) = self.message.into_parts();
        (body, headers, self.reply)
    }
}

/// A one-shot typed reply capability that can be moved to another task.
/// Dropping it without replying closes the request's reply channel.
///
/// ```compile_fail,E0382
/// use vertx_rs::TypedReplyHandle;
///
/// fn reply_twice(reply: TypedReplyHandle<usize>) {
///     let _ = reply.reply(1);
///     let _ = reply.reply(2);
/// }
/// ```
pub struct TypedReplyHandle<Resp> {
    trace: MessageTrace,
    tx: oneshot::Sender<Result<ResponseMessage<Resp>>>,
}

impl<Resp: Send + 'static> TypedReplyHandle<Resp> {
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

    pub(super) fn complete(self, reply: Result<ResponseMessage<Resp>>) -> Result<()> {
        let outcome = if reply.is_ok() {
            "sent"
        } else {
            "recipient_failure"
        };
        let result = self.tx.send(reply).map_err(|_| VertxError::ReplyClosed);
        self.trace.reply(if result.is_ok() {
            outcome
        } else {
            "reply_closed"
        });
        result
    }
}
