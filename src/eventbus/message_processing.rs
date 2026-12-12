use super::MessageStage;
use super::trace::{MessageTrace, Trace, empty_scope};
use crate::Result;
use crate::context::Context;
use crate::error::{panic_error, retain_failure};
use crate::task::TraceScope;
use futures::FutureExt;
use std::future::poll_fn;
use std::mem::DropGuard;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::Instant;

/// Shared for the lifetime of this subscription. Its managed task always
/// enters the same logical Context and Dispatch, including after migration.
pub(super) struct Handler<'a> {
    pub context: &'a Context,
    pub has_dispatch: bool,
}

impl Handler<'_> {
    #[inline]
    pub(super) fn immediate(
        &self,
        trace: MessageTrace,
        callback: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        if trace.is_some() || self.has_dispatch {
            let activity = Activity::new(self, trace);
            return activity.in_scope(|| self.invoke(callback));
        }
        let diagnostics = self.context.diagnostics();
        diagnostics.handler_activity(1);
        let _active = DropGuard::new(diagnostics, |d| d.handler_activity(-1));
        self.invoke(callback)
    }

    #[inline]
    fn invoke(&self, callback: impl FnOnce() -> Result<()>) -> Result<()> {
        match catch_unwind(AssertUnwindSafe(callback)) {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) if self.context.is_expected_cancellation(&error) => Err(error),
            Ok(Err(error)) => {
                self.context
                    .report_error(&error, crate::diagnostics::ErrorSource::Message);
                Ok(())
            }
            Err(payload) => {
                self.context.report_error(
                    &panic_error(payload),
                    crate::diagnostics::ErrorSource::Message,
                );
                Ok(())
            }
        }
    }

    pub(super) fn start<F>(
        &self,
        trace: MessageTrace,
        callback: impl FnOnce() -> Option<F>,
    ) -> Option<Operation<'_, F>> {
        let activity = Activity::new(self, trace);
        let future = activity.in_scope(|| match catch_unwind(AssertUnwindSafe(callback)) {
            Ok(future) => future,
            Err(payload) => {
                self.context.report_error(
                    &panic_error(payload),
                    crate::diagnostics::ErrorSource::Message,
                );
                None
            }
        })?;
        Some(Operation {
            future: Some(future),
            activity,
        })
    }
}

struct Activity<'a> {
    handler: &'a Handler<'a>,
    scope: Option<TraceScope>,
    observation: Option<(Arc<Trace>, Instant)>,
}

impl<'a> Activity<'a> {
    fn new(handler: &'a Handler<'a>, trace: MessageTrace) -> Self {
        let scope = trace
            .as_ref()
            .and_then(|t| t.processing_scope(handler.context))
            .or_else(|| handler.has_dispatch.then(empty_scope));
        let observation = trace.filter(|t| t.sampled()).map(|t| (t, Instant::now()));
        handler.context.diagnostics().handler_activity(1);
        Self {
            handler,
            scope,
            observation,
        }
    }

    fn in_scope<T>(&self, callback: impl FnOnce() -> T) -> T {
        match &self.scope {
            Some(scope) => scope.in_scope(callback),
            None => callback(),
        }
    }

    fn report(&self, error: &crate::VertxError) {
        self.in_scope(|| {
            self.handler
                .context
                .report_error(error, crate::diagnostics::ErrorSource::Message)
        });
    }

    fn cleanup(&self, drop_future: impl FnOnce()) {
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| self.in_scope(drop_future))) {
            self.report(&panic_error(payload));
        }
    }
}

impl Drop for Activity<'_> {
    fn drop(&mut self) {
        self.handler.context.diagnostics().handler_activity(-1);
        if let Some((trace, started)) = &self.observation {
            trace.record(MessageStage::Processed(started.elapsed()));
        }
    }
}

// Before first poll the operation owns the unpinned Future. After first
// poll its guard clears the pinned slot under the sender's scope, even on abort.
pub(super) struct Operation<'a, F> {
    future: Option<F>,
    activity: Activity<'a>,
}

impl<F: Future<Output = Result<()>>> Operation<'_, F> {
    pub(super) async fn run(mut self) -> Result<()> {
        let activity = &self.activity;
        let slot = std::pin::pin!(self.future.take());
        let mut guard = DropGuard::new(slot, |mut slot| activity.cleanup(|| slot.set(None)));
        let future =
            poll_fn(|cx| activity.in_scope(|| guard.as_mut().as_pin_mut().unwrap().poll(cx)));
        let mut outcome = AssertUnwindSafe(future)
            .catch_unwind()
            .await
            .unwrap_or_else(|payload| Err(panic_error(payload)));
        let mut slot = DropGuard::dismiss(guard);
        if let Err(payload) =
            catch_unwind(AssertUnwindSafe(|| activity.in_scope(|| slot.set(None))))
        {
            retain_failure(&mut outcome, panic_error(payload));
        }
        if let Err(error) = outcome {
            if activity.handler.context.is_expected_cancellation(&error) {
                return Err(error);
            }
            activity.report(&error);
        }
        Ok(())
    }
}

impl<F> Drop for Operation<'_, F> {
    fn drop(&mut self) {
        if let Some(future) = self.future.take() {
            self.activity.cleanup(|| drop(future));
        }
    }
}
