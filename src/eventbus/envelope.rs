use super::Headers;
use crate::task::TraceScope;

pub(crate) fn next_message_id() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}
#[derive(Clone)]
pub(crate) struct MessageTrace {
    pub id: u64,
    pub request_id: Option<u64>,
    source: TraceScope,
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
            source: TraceScope {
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
            },
            address: address.into(),
            instance: diagnostics.instance,
            enabled: diagnostics.options.enabled,
            created: std::time::Instant::now(),
            enqueued: None,
        }
    }
    pub(super) fn processing_scope(&self, ctx: &crate::context::Context) -> TraceScope {
        TraceScope {
            span: self.processing_span(ctx),
            dispatch: self.source.dispatch.clone(),
        }
    }

    fn processing_span(&self, ctx: &crate::context::Context) -> tracing::Span {
        if !self.enabled {
            return tracing::Span::none();
        }
        let task_id = ctx.diagnostics().current_task_id();
        tracing::dispatcher::with_default(&self.source.dispatch, || {
            // The message's parent may describe its sender. Name the receiving
            // execution explicitly so causal ancestry cannot masquerade as CURRENT.
            tracing::debug_span!(parent: &self.source.span, "message_handler", instance_id = self.instance,
                deployment_id = ctx.deployment_id().as_ref().map(tracing::field::display), context_id = %ctx.id(),
                task_id = task_id.as_ref().map(tracing::field::display))
        })
    }
    pub fn mark_enqueued(&mut self) -> Option<Self> {
        self.enqueued = Some(std::time::Instant::now());
        self.enabled.then(|| self.clone())
    }
    pub fn log_enqueued(&self) {
        let _dispatch = tracing::dispatcher::set_default(&self.source.dispatch);
        let _span = self.source.span.enter();
        tracing::trace!(instance_id = self.instance, message_id = self.id, request_id = ?self.request_id, address = %self.address, admission_wait = ?self.enqueued.map(|at| at.duration_since(self.created)), "message enqueued");
    }
    pub fn dequeue(&self) {
        if !self.enabled {
            return;
        }
        let _dispatch = tracing::dispatcher::set_default(&self.source.dispatch);
        let _span = self.source.span.enter();
        tracing::trace!(instance_id = self.instance, message_id = self.id, request_id = ?self.request_id, address = %self.address, queue_residence = ?self.enqueued.map(|at| at.elapsed()), "message dequeued");
    }
    pub fn reply(&self, outcome: &'static str) {
        if !self.enabled {
            return;
        }
        let _dispatch = tracing::dispatcher::set_default(&self.source.dispatch);
        let _span = self.source.span.enter();
        tracing::debug!(instance_id = self.instance, message_id = self.id, request_id = ?self.request_id, address = %self.address, outcome, "request reply");
    }
}
pub(super) struct Queued<M> {
    pub(super) trace: MessageTrace,
    pub(super) message: M,
}

/// A received one-way message with headers.
///
/// ```compile_fail,E0599
/// use vertx_rs::{EventBus, MessageAddress, Result};
///
/// const NEWS: MessageAddress<u32> = MessageAddress::new("news");
/// fn reply_to_broadcast(bus: &EventBus) -> Result<()> {
///     bus.consumer(&NEWS)?.handler(|message| message.reply(2))?;
///     Ok(())
/// }
/// ```
pub struct Envelope<T> {
    body: T,
    headers: Headers,
}
impl<T> Envelope<T> {
    pub(super) fn new(body: T, headers: Headers) -> Self {
        Self { body, headers }
    }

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
/// use vertx_rs::eventbus::ResponseMessage;
///
/// fn reply_again(response: ResponseMessage<u32>) {
///     let _ = response.reply(42);
/// }
/// ```
#[derive(Debug)]
pub struct ResponseMessage<T> {
    body: T,
    headers: Headers,
}

impl<T> From<T> for ResponseMessage<T> {
    fn from(body: T) -> Self {
        Self::new(body, Headers::new())
    }
}

impl<T> ResponseMessage<T> {
    /// Creates a response with the supplied body and headers.
    pub fn new(body: T, headers: Headers) -> Self {
        Self { body, headers }
    }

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
