use super::consumer::{ConsumerState, spawn_handler};
use super::envelope::{ErasedEnvelope, MessageTrace};
use super::{DeliveryOptions, Envelope, Headers, MessageProcessing};
use crate::context::ExceptionHandler;
use crate::{Result, TaskHandle, VertxError};
use futures::{Stream, StreamExt, stream::FusedStream};
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll};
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

/// A request subscription with a fixed reply type. Dropping it unregisters
/// the subscription.
pub struct RequestConsumer<Req, Resp> {
    state: ConsumerState,
    types: RequestTypes<Req, Resp>,
    _request: PhantomData<Req>,
}

// The request type is a marker. The cancellation future is pinned in the state.
impl<Req, Resp> Unpin for RequestConsumer<Req, Resp> {}

impl<Req: Send + 'static, Resp: Send + 'static> RequestConsumer<Req, Resp> {
    pub(super) fn new(state: ConsumerState) -> Self {
        Self {
            state,
            types: PhantomData,
            _request: PhantomData,
        }
    }

    /// Starts a managed task that awaits the callback for each request before
    /// receiving the next one. The callback can reply or fail using the request.
    /// Call this in the Context that registered the subscription. See
    /// [`super::Consumer::handler`] for tracing, errors and task ownership.
    pub fn handler<Fut>(
        self,
        callback: impl FnMut(IncomingRequest<Req, Resp>) -> Fut + Send + 'static,
    ) -> Result<TaskHandle<()>>
    where
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        spawn_handler(
            self.state.handler_context()?,
            self,
            IncomingRequest::processing,
            callback,
        )
    }

    /// Returns the address of this subscription.
    pub fn address(&self) -> &str {
        self.state.address()
    }

    /// Pulls the next request. A terminal failure is returned once.
    pub async fn recv(&mut self) -> Result<Option<IncomingRequest<Req, Resp>>> {
        self.next().await.transpose()
    }

    /// Sets the hook used when processing requests received after this call.
    /// The hook is used by [`Self::handler`] and [`MessageProcessing::run`].
    pub fn set_exception_handler(&mut self, handler: impl Fn(&VertxError) + Send + Sync + 'static) {
        self.state.set_exception_handler(handler);
    }

    /// Restores the deployment and instance fallback for later requests.
    pub fn clear_exception_handler(&mut self) {
        self.state.clear_exception_handler();
    }
}

impl<Req: Send + 'static, Resp: Send + 'static> Stream for RequestConsumer<Req, Resp> {
    type Item = Result<IncomingRequest<Req, Resp>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut()
            .state
            .poll_next_with(cx, IncomingRequest::from_erased)
    }
}

impl<Req: Send + 'static, Resp: Send + 'static> FusedStream for RequestConsumer<Req, Resp> {
    fn is_terminated(&self) -> bool {
        self.state.is_terminated()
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
    fn from_erased(
        mut envelope: ErasedEnvelope,
        address: &str,
        exception_handler: Option<ExceptionHandler>,
    ) -> Result<Self>
    where
        Req: Send + 'static,
    {
        let tx = envelope
            .reply_to
            .take()
            .ok_or_else(|| VertxError::Other("typed request has no reply channel".into()))?;
        let trace = envelope.trace.clone();
        Ok(Self {
            message: envelope.into_message(address, exception_handler)?,
            reply: TypedReplyHandle {
                tx,
                trace,
                response: PhantomData,
            },
        })
    }

    /// Borrows the request body.
    pub fn body(&self) -> &Req {
        self.message.body()
    }

    /// Returns the request headers.
    pub fn headers(&self) -> &Headers {
        self.message.headers()
    }

    /// Captures the request's tracing and subscription hook for one operation.
    /// This lets the operation own the request and reply with its declared type.
    pub fn processing(&self) -> MessageProcessing {
        self.message.processing()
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
