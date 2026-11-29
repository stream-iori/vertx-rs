use super::{Headers, MessageProcessing};
use crate::context::ExceptionHandler;
use crate::{Result, VertxError};
use std::any::Any;
use tokio::sync::oneshot;

pub(crate) fn next_message_id() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}
#[derive(Clone)]
pub(crate) struct MessageTrace {
    pub id: u64,
    pub request_id: Option<u64>,
    pub span: tracing::Span,
    pub dispatch: tracing::Dispatch,
    address: std::sync::Arc<str>,
    instance: u64,
    enabled: bool,
    created: std::time::Instant,
    enqueued: Option<std::time::Instant>,
}
impl MessageTrace {
    pub fn new(
        diagnostics: &crate::diagnostics::Diagnostics,
        address: &str,
        request_id: Option<u64>,
    ) -> Self {
        let id = request_id.unwrap_or_else(next_message_id);
        Self {
            id,
            request_id,
            span: if diagnostics.options.enabled {
                tracing::debug_span!(
                    "message",
                    instance_id = diagnostics.instance,
                    message_id = id,
                    ?request_id,
                    address
                )
            } else {
                tracing::Span::none()
            },
            dispatch: tracing::dispatcher::get_default(Clone::clone),
            address: address.into(),
            instance: diagnostics.instance,
            enabled: diagnostics.options.enabled,
            created: std::time::Instant::now(),
            enqueued: None,
        }
    }
    pub(super) fn instance(&self) -> u64 {
        self.instance
    }

    pub(super) fn processing_span(&self, ctx: &crate::context::Context) -> tracing::Span {
        if !self.enabled {
            return tracing::Span::none();
        }
        let task_id = ctx.diagnostics().current_task_id();
        tracing::dispatcher::with_default(&self.dispatch, || {
            // The message's parent may describe its sender. Name the receiving
            // execution explicitly so causal ancestry cannot masquerade as CURRENT.
            tracing::debug_span!(parent: &self.span, "message_handler", instance_id = self.instance,
                deployment_id = ctx.deployment_id().as_ref().map(tracing::field::display), context_id = %ctx.id(),
                task_id = task_id.as_ref().map(tracing::field::display))
        })
    }
    pub fn mark_enqueued(&mut self) -> Option<Self> {
        self.enqueued = Some(std::time::Instant::now());
        self.enabled.then(|| self.clone())
    }
    pub fn log_enqueued(&self) {
        let _dispatch = tracing::dispatcher::set_default(&self.dispatch);
        let _span = self.span.enter();
        tracing::trace!(instance_id = self.instance, message_id = self.id, request_id = ?self.request_id, address = %self.address, admission_wait = ?self.enqueued.map(|at| at.duration_since(self.created)), "message enqueued");
    }
    pub fn dequeue(&self) {
        if !self.enabled {
            return;
        }
        let _dispatch = tracing::dispatcher::set_default(&self.dispatch);
        let _span = self.span.enter();
        tracing::trace!(instance_id = self.instance, message_id = self.id, request_id = ?self.request_id, address = %self.address, queue_residence = ?self.enqueued.map(|at| at.elapsed()), "message dequeued");
    }
    pub fn reply(&self, outcome: &'static str) {
        if !self.enabled {
            return;
        }
        let _dispatch = tracing::dispatcher::set_default(&self.dispatch);
        let _span = self.span.enter();
        tracing::debug!(instance_id = self.instance, message_id = self.id, request_id = ?self.request_id, address = %self.address, outcome, "request reply");
    }
}
pub(crate) struct ErasedEnvelope {
    pub trace: MessageTrace,
    pub body: Box<dyn Any + Send>,
    pub headers: Headers,
    pub reply_to: Option<oneshot::Sender<Result<ErasedEnvelope>>>,
}
impl ErasedEnvelope {
    pub(super) fn into_message<T: Send + 'static>(
        self,
        address: &str,
        exception_handler: Option<ExceptionHandler>,
    ) -> Result<Envelope<T>> {
        if self.reply_to.is_some() {
            return Err(VertxError::Other(
                "message has an unexpected reply channel".into(),
            ));
        }
        Ok(Envelope {
            body: decode_body(self.body, address)?,
            headers: self.headers,
            processing: MessageProcessing::new(self.trace, exception_handler),
        })
    }

    pub(super) fn into_response<T: Send + 'static>(self, address: &str) -> Result<Response<T>> {
        Ok(Response {
            body: decode_body(self.body, address)?,
            headers: self.headers,
        })
    }
}

fn decode_body<T: Send + 'static>(body: Box<dyn Any + Send>, address: &str) -> Result<T> {
    body.downcast::<T>()
        .map(|body| *body)
        .map_err(|_| VertxError::TypeMismatch(address.into()))
}

/// A received one-way message with headers and a processing context.
///
/// ```compile_fail,E0599
/// use vertx_rs::{EventBus, MessageAddress, Result};
///
/// const NEWS: MessageAddress<u32> = MessageAddress::new("news");
/// async fn reply_to_broadcast(bus: &EventBus) -> Result<()> {
///     let mut inbox = bus.consumer(&NEWS)?;
///     bus.publish(&NEWS, 1)?;
///     inbox.recv().await?.unwrap().reply(2)
/// }
/// ```
pub struct Envelope<T> {
    processing: MessageProcessing,
    body: T,
    headers: Headers,
}
impl<T> Envelope<T> {
    /// Borrows the typed message body.
    pub fn body(&self) -> &T {
        &self.body
    }
    /// Borrows the body mutably.
    pub fn body_mut(&mut self) -> &mut T {
        &mut self.body
    }
    /// Returns the headers attached by the sender.
    pub fn headers(&self) -> &Headers {
        &self.headers
    }
    /// Captures the message's tracing and subscription hook for one operation.
    /// This lets the operation own the message.
    pub fn processing(&self) -> MessageProcessing {
        self.processing.clone()
    }
    /// Takes both the body and headers.
    pub fn into_parts(self) -> (T, Headers) {
        (self.body, self.headers)
    }
    /// Takes the body.
    pub fn into_body(self) -> T {
        self.body
    }
}

/// The body and headers of a completed EventBus request.
///
/// ```compile_fail,E0599
/// use vertx_rs::Response;
///
/// fn reply_again(response: Response<u32>) {
///     let _ = response.reply(42);
/// }
/// ```
#[derive(Debug)]
pub struct Response<T> {
    body: T,
    headers: Headers,
}

impl<T> Response<T> {
    /// Borrows the response body.
    pub fn body(&self) -> &T {
        &self.body
    }

    /// Borrows the headers attached to the response.
    pub fn headers(&self) -> &Headers {
        &self.headers
    }

    /// Takes the response body.
    pub fn into_body(self) -> T {
        self.body
    }

    /// Takes both the body and headers.
    pub fn into_parts(self) -> (T, Headers) {
        (self.body, self.headers)
    }
}
