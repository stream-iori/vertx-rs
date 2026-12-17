use std::pin::Pin;
use std::task::{Context, Poll};

/// The subscriber may use the current default dispatch to release a parent
/// when its last child closes. The span itself must drop under its own dispatch,
/// even if the future never ran or the message was discarded from a queue.
#[derive(Clone)]
pub(crate) struct TraceScope {
    pub dispatch: tracing::Dispatch,
    pub span: tracing::Span,
}

impl TraceScope {
    pub fn in_scope<T>(&self, f: impl FnOnce() -> T) -> T {
        tracing::dispatcher::with_default(&self.dispatch, || self.span.in_scope(f))
    }
}

impl Drop for TraceScope {
    fn drop(&mut self) {
        if !self.span.is_disabled() {
            let _dispatch = tracing::dispatcher::set_default(&self.dispatch);
            drop(std::mem::replace(&mut self.span, tracing::Span::none()));
        }
    }
}

/// Restore the caller's dispatch after each poll and after user state drops.
pub(crate) struct TracedFuture<F> {
    future: Option<Pin<Box<F>>>,
    trace: TraceScope,
}

impl<F> TracedFuture<F> {
    pub fn new(future: F, trace: TraceScope) -> Self {
        Self {
            future: Some(Box::pin(future)),
            trace,
        }
    }
}

impl<F: Future> Future for TracedFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        this.trace.in_scope(|| {
            this.future
                .as_mut()
                .expect("future exists until Drop")
                .as_mut()
                .poll(cx)
        })
    }
}

impl<F> Drop for TracedFuture<F> {
    fn drop(&mut self) {
        self.trace.in_scope(|| drop(self.future.take()));
    }
}
