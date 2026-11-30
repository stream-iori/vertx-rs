use super::consumer::ConsumerConfig;
use super::envelope::{ErasedEnvelope, MessageTrace};
use super::route::RouteKind;
use super::{DeliveryOptions, Envelope, Headers};
use crate::{Result, TaskHandle, VertxError};
use std::future::Future;
use std::marker::PhantomData;
use tokio::sync::oneshot;

// The route is registered against the exact TypeIds of both parameters.
type RequestTypes<Req, Resp> = PhantomData<fn(Req, Resp) -> (Req, Resp)>;

/// An address shared by requesters and consumers, with one request and reply
/// type. Pass it to [`super::EventBus::request`] and [`super::EventBus::consumer`].
/// Independent declarations are checked at runtime.
///
/// ```
/// use vertx_rs::{RequestAddress, Result, Vertx};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<()> {
/// let vertx = Vertx::builder().event_loop_threads(1).worker_threads(1).build()?;
/// vertx.run_on_context(|vertx| async move {
///     vertx.event_bus().consumer(&LENGTH)?.handler(async |request| {
///         let length = request.body().len();
///         request.reply(length)
///     })?;
///     Ok(())
/// })?.await?;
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
///     bus.consumer(&LENGTH)?.handler(async |request| request.reply("four"))?;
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

    /// Returns the configured address.
    pub fn address(&self) -> &'a str {
        self.address
    }
}

/// Configuration for a request subscription with a fixed reply type.
pub struct RequestConsumer<Req, Resp> {
    config: ConsumerConfig,
    types: RequestTypes<Req, Resp>,
}

impl<Req: Send + 'static, Resp: Send + 'static> RequestConsumer<Req, Resp> {
    pub(super) fn new(config: ConsumerConfig) -> Self {
        Self {
            config,
            types: PhantomData,
        }
    }

    /// Registers and starts a managed request handler in the current Context.
    /// The callback can reply or fail using the received request. See
    /// [`super::Consumer::handler`] for tracing, errors and task ownership.
    pub fn handler<Fut>(
        self,
        callback: impl FnMut(IncomingRequest<Req, Resp>) -> Fut + Send + 'static,
    ) -> Result<TaskHandle<()>>
    where
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.config.handler(
            RouteKind::request::<Req, Resp>(),
            IncomingRequest::from_erased,
            callback,
        )
    }

    /// Registers and starts a potentially non-Send handler on the current
    /// EventLoop. See [`super::Consumer::handler_local`].
    pub fn handler_local<Fut>(
        self,
        callback: impl FnMut(IncomingRequest<Req, Resp>) -> Fut + 'static,
    ) -> Result<TaskHandle<()>>
    where
        Fut: Future<Output = Result<()>> + 'static,
    {
        self.config.handler_local(
            RouteKind::request::<Req, Resp>(),
            IncomingRequest::from_erased,
            callback,
        )
    }

    /// Returns the configured address.
    pub fn address(&self) -> &str {
        self.config.address()
    }

    /// Sets the hook used to report individual request failures after startup.
    pub fn set_exception_handler(&mut self, handler: impl Fn(&VertxError) + Send + Sync + 'static) {
        self.config.set_exception_handler(handler);
    }

    /// Restores the deployment and instance fallback before startup.
    pub fn clear_exception_handler(&mut self) {
        self.config.clear_exception_handler();
    }
}

/// An incoming typed request with a one-shot reply of type `Resp`.
///
/// ```compile_fail,E0308
/// use vertx_rs::IncomingRequest;
///
/// fn wrong_reply(request: IncomingRequest<String, usize>) {
///     let _ = request.reply(String::from("wrong type"));
/// }
/// ```
pub struct IncomingRequest<Req, Resp> {
    message: Envelope<Req>,
    reply: TypedReplyHandle<Resp>,
}

impl<Req, Resp: Send + 'static> IncomingRequest<Req, Resp> {
    fn from_erased(mut envelope: ErasedEnvelope, address: &str) -> Result<(Self, MessageTrace)>
    where
        Req: Send + 'static,
    {
        let tx = envelope
            .reply_to
            .take()
            .ok_or_else(|| VertxError::Other("typed request has no reply channel".into()))?;
        let (message, trace) = envelope.into_message(address)?;
        Ok((
            Self {
                message,
                reply: TypedReplyHandle {
                    tx,
                    trace: trace.clone(),
                    response: PhantomData,
                },
            },
            trace,
        ))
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
    tx: oneshot::Sender<Result<ErasedEnvelope>>,
    response: PhantomData<fn(Resp) -> Resp>,
}

impl<Resp: Send + 'static> TypedReplyHandle<Resp> {
    /// Sends a reply with empty headers. A late reply returns `ReplyClosed`.
    pub fn reply(self, response: Resp) -> Result<()> {
        self.reply_with(response, DeliveryOptions::new())
    }

    /// Sends a reply with explicit headers.
    pub fn reply_with(self, response: Resp, options: DeliveryOptions) -> Result<()> {
        let result = self
            .tx
            .send(Ok(ErasedEnvelope {
                trace: self.trace.clone(),
                body: Box::new(response),
                headers: options.into_headers(),
                reply_to: None,
            }))
            .map_err(|_| VertxError::ReplyClosed);
        self.trace.reply(if result.is_ok() {
            "sent"
        } else {
            "reply_closed"
        });
        result
    }

    /// Sends a `RecipientFailure` to the requester.
    pub fn fail(self, code: i32, message: impl Into<String>) -> Result<()> {
        let result = self
            .tx
            .send(Err(VertxError::RecipientFailure {
                code,
                message: message.into(),
            }))
            .map_err(|_| VertxError::ReplyClosed);
        self.trace.reply(if result.is_ok() {
            "recipient_failure"
        } else {
            "reply_closed"
        });
        result
    }
}
