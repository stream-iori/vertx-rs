use super::envelope::MessageTrace;
use crate::context::{Context, ExceptionHandler, retire_exception_handler};
use crate::error::{panic_error, retain_failure};
use crate::task::TracedFuture;
use crate::{ContextId, Result, VertxError};
use futures::FutureExt;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use tracing::{Dispatch, Span};

pub(super) struct ProcessingFuture<F> {
    future: Option<TracedFuture<F>>,
    context_id: ContextId,
    span: Span,
    dispatch: Dispatch,
    exception_handler: Option<ExceptionHandler>,
}

impl<F: Future<Output = Result<()>>> ProcessingFuture<F> {
    pub(super) fn start(
        trace: MessageTrace,
        exception_handler: Option<&ExceptionHandler>,
        callback: impl FnOnce() -> Option<F>,
    ) -> Result<Option<Self>> {
        let ctx = Context::current().ok_or(VertxError::ContextMismatch)?;
        ctx.ensure_accepting_work()?;
        let span = trace.processing_span(&ctx);
        let dispatch = trace.dispatch;
        let future = tracing::dispatcher::with_default(&dispatch, || {
            span.in_scope(|| match catch_unwind(AssertUnwindSafe(callback)) {
                Ok(future) => future,
                Err(payload) => {
                    ctx.report_error_with_handler(&panic_error(payload), exception_handler);
                    None
                }
            })
        });
        // Install the drop boundary before the operation can enter the
        // in-flight set. It may be cancelled before its first poll.
        Ok(future.map(|future| Self {
            future: Some(TracedFuture::new(future, dispatch.clone(), span.clone())),
            context_id: ctx.id(),
            span,
            dispatch,
            exception_handler: exception_handler.cloned(),
        }))
    }

    pub(super) async fn run(mut self) -> Result<()> {
        let future = self
            .future
            .as_mut()
            .expect("operation starts with a future");
        let mut outcome = AssertUnwindSafe(future)
            .catch_unwind()
            .await
            .unwrap_or_else(|payload| Err(panic_error(payload)));
        if let Err(payload) = self.drop_future() {
            retain_failure(&mut outcome, panic_error(payload));
        }
        if let Err(error) = outcome {
            let ctx = self.context().ok_or(VertxError::ContextMismatch)?;
            if ctx.is_expected_cancellation(&error) {
                return Err(error);
            }
            self.report_error(&ctx, &error);
        }
        Ok(())
    }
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
        tracing::dispatcher::with_default(&self.dispatch, || {
            self.span.in_scope(|| {
                ctx.report_error_with_handler(error, self.exception_handler.as_ref());
            });
        });
    }
}

impl<F> Drop for ProcessingFuture<F> {
    fn drop(&mut self) {
        let failure = self.drop_future();
        if let Err(payload) = failure {
            if let Some(ctx) = self.context() {
                self.report_error(&ctx, &panic_error(payload));
            } else {
                retire_exception_handler(self.exception_handler.take());
                resume_unwind(payload);
            }
        }
        retire_exception_handler(self.exception_handler.take());
    }
}
