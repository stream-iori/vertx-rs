use crate::context::{Context, ErrorPhase, ErrorSource};
use crate::diagnostics::catch_panic;
use crate::error::retain_failure;
use crate::{Result, VertxError};
use std::mem::DropGuard;

/// Counts an in-flight callback through completion or cancellation.
/// Logging uses the subscription task's Context and tracing scope.
pub(super) struct HandlerActivity<'a> {
    context: &'a Context,
}

impl<'a> HandlerActivity<'a> {
    pub(super) fn new(context: &'a Context) -> Self {
        context.diagnostics().handler_activity(1);
        Self { context }
    }

    #[inline]
    pub(super) fn immediate(self, callback: impl FnOnce() -> Result<()>) -> Result<()> {
        catch_panic(callback)
            .flatten()
            .or_else(|error| handle_callback_error(self.context, error, ErrorPhase::Invoke))
    }

    pub(super) fn start<F>(self, callback: impl FnOnce() -> Option<F>) -> Option<Operation<'a, F>> {
        let future = match catch_panic(callback) {
            Ok(future) => future?,
            Err(error) => {
                self.context
                    .report_error(&error, ErrorSource::Message, ErrorPhase::Construct);
                return None;
            }
        };
        Some(Operation {
            future: Some(future),
            activity: self,
        })
    }

    fn cleanup(&self, drop_future: impl FnOnce()) {
        if let Err(error) = catch_panic(drop_future) {
            self.context
                .report_error(&error, ErrorSource::Message, ErrorPhase::Drop);
        }
    }
}

// ReplySender counts a late delivery at the send site. A callback can
// propagate ReplyClosed directly without reporting it a second time.
fn handle_callback_error(context: &Context, error: VertxError, phase: ErrorPhase) -> Result<()> {
    if matches!(error, VertxError::ReplyClosed) {
        return Ok(());
    }
    if context.is_expected_cancellation(&error) {
        return Err(error);
    }
    context.report_error(&error, ErrorSource::Message, phase);
    Ok(())
}

impl Drop for HandlerActivity<'_> {
    fn drop(&mut self) {
        self.context.diagnostics().handler_activity(-1);
    }
}

// Before the first poll Operation owns the future. Once pinned, the guard
// catches destructor panics even if the subscription is cancelled while pending.
pub(super) struct Operation<'a, F> {
    future: Option<F>,
    activity: HandlerActivity<'a>,
}

impl<F: Future<Output = Result<()>>> Operation<'_, F> {
    pub(super) async fn run(mut self) -> Result<()> {
        let activity = &self.activity;
        let slot = std::pin::pin!(self.future.take());
        let mut guard = DropGuard::new(slot, |mut slot| activity.cleanup(|| slot.set(None)));
        let future = guard
            .as_mut()
            .as_pin_mut()
            .expect("operation owns its callback future");
        let mut outcome = crate::diagnostics::catch_future(future).await;
        let mut slot = DropGuard::dismiss(guard);
        let mut phase = ErrorPhase::Poll;
        if let Err(error) = catch_panic(|| slot.set(None)) {
            if outcome.is_ok() {
                phase = ErrorPhase::Drop;
            }
            retain_failure(&mut outcome, error);
        }
        outcome.or_else(|error| handle_callback_error(activity.context, error, phase))
    }
}

impl<F> Drop for Operation<'_, F> {
    fn drop(&mut self) {
        if let Some(future) = self.future.take() {
            self.activity.cleanup(|| drop(future));
        }
    }
}
