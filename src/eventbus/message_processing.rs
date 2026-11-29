use super::envelope::MessageTrace;
use crate::context::{Context, ExceptionHandler, retire_exception_handler};
use crate::error::{panic_error, retain_failure};
use crate::task::TracedFuture;
use crate::{ContextId, Result, VertxError};
use futures::FutureExt;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use tracing::Span;

/// Tracing and exception reporting for a single message's processing future.
/// Create it from a received message before moving the message into the future.
#[derive(Clone)]
#[must_use]
pub struct MessageProcessing {
    trace: MessageTrace,
    exception_handler: Option<ExceptionHandler>,
}

impl MessageProcessing {
    pub(super) fn new(trace: MessageTrace, exception_handler: Option<ExceptionHandler>) -> Self {
        Self {
            trace,
            exception_handler,
        }
    }

    /// Awaits one operation in a managed task of the message's Vertx instance.
    /// Scope admission errors and expected cancellation are returned to the
    /// task. An unrelated Context returns [`VertxError::ContextMismatch`].
    /// Other errors and unwind panics are reported to the subscription hook,
    /// falling back to the deployment and instance. After reporting, this
    /// returns `Ok(())` so the task can receive a later message.
    ///
    /// ```
    /// # use vertx_rs::{RequestConsumer, Result};
    /// # async fn consume(mut inbox: RequestConsumer<i32, i32>) -> Result<()> {
    /// while let Some(request) = inbox.recv().await? {
    ///     request.processing().run(async move {
    ///         let doubled = *request.body() * 2;
    ///         request.reply(doubled)
    ///     }).await?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn run(self, future: impl Future<Output = Result<()>>) -> Result<()> {
        let (context_id, span) = {
            let ctx = Context::current()
                .filter(|ctx| ctx.diagnostics().instance == self.trace.instance())
                .ok_or(VertxError::ContextMismatch)?;
            ctx.ensure_accepting_work()?;
            (ctx.id(), self.trace.processing_span(&ctx))
        };
        let mut operation = ProcessingFuture {
            future: Some(TracedFuture::new(
                future,
                self.trace.dispatch.clone(),
                span.clone(),
            )),
            context_id,
            span,
            processing: self,
        };
        let future = operation
            .future
            .as_mut()
            .expect("operation starts with a future");
        let mut outcome = AssertUnwindSafe(future)
            .catch_unwind()
            .await
            .unwrap_or_else(|payload| Err(panic_error(payload)));
        if let Err(payload) = operation.drop_future() {
            retain_failure(&mut outcome, panic_error(payload));
        }
        if let Err(error) = outcome {
            let ctx = operation.context().ok_or(VertxError::ContextMismatch)?;
            if ctx.is_expected_cancellation(&error) {
                return Err(error);
            }
            operation.report_error(&ctx, &error);
        }
        Ok(())
    }
}

impl Drop for MessageProcessing {
    fn drop(&mut self) {
        retire_exception_handler(self.exception_handler.take());
    }
}

struct ProcessingFuture<F> {
    future: Option<TracedFuture<F>>,
    context_id: ContextId,
    span: Span,
    processing: MessageProcessing,
}

impl<F> ProcessingFuture<F> {
    fn context(&self) -> Option<Context> {
        Context::current().filter(|ctx| ctx.id() == self.context_id)
    }

    fn drop_future(&mut self) -> std::thread::Result<()> {
        if let Some(future) = self.future.take() {
            catch_unwind(AssertUnwindSafe(|| drop(future)))?;
        }
        Ok(())
    }

    fn report_error(&self, ctx: &Context, error: &VertxError) {
        tracing::dispatcher::with_default(&self.processing.trace.dispatch, || {
            self.span.in_scope(|| {
                ctx.report_error_with_handler(error, self.processing.exception_handler.as_ref());
            });
        });
    }
}

impl<F> Drop for ProcessingFuture<F> {
    fn drop(&mut self) {
        // Cancellation can drop the operation before run observes its outcome.
        if let Err(payload) = self.drop_future() {
            if let Some(ctx) = self.context() {
                self.report_error(&ctx, &panic_error(payload));
            } else {
                resume_unwind(payload);
            }
        }
    }
}
