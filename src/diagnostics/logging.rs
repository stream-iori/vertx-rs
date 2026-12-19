use super::{CloseStage, DeploymentStage, Diagnostics, ErrorTrace, LOG_TARGET, catch_panic};
use crate::deployment::DeploymentScope;
use std::io::Write;

// Lifecycle events must never prevent stop, error delivery or thread joins.
// Run only the log emission here, after updating state and releasing locks.
pub(crate) fn lifecycle_log(emit: impl FnOnce()) {
    if let Err(error) = catch_panic(emit)
        && let Some(trace) = error.trace()
    {
        // A failing subscriber cannot report its own failure.
        let _ = writeln!(
            std::io::stderr(),
            "logging panic at {}\n{trace}",
            trace.location
        );
    }
}

// A process without a subscriber still needs the original stack. Do not
// include the application message in framework logs.
pub(crate) fn log_trace(error: &crate::VertxError) -> Option<&ErrorTrace> {
    let trace = error.trace()?;
    if tracing::dispatcher::get_default(|d| d.is::<tracing::subscriber::NoSubscriber>()) {
        let _ = writeln!(
            std::io::stderr(),
            "{} at {}\nstack backtrace:\n{}",
            error.kind(),
            trace.location,
            trace
        );
    }
    Some(trace)
}

pub(crate) fn log_drop_failure(error: crate::VertxError, reason: &'static str) {
    lifecycle_log(|| {
        let trace = log_trace(&error);
        tracing::error!(
            target: LOG_TARGET,
            error_kind = error.kind(),
            location = trace.map(|t| t.location.as_str()),
            backtrace = trace.map(tracing::field::display),
            "{reason}"
        )
    });
}

impl Diagnostics {
    pub fn trace_deployment(&self, scope: &DeploymentScope, stage: DeploymentStage) {
        if self.options.enabled() {
            lifecycle_log(|| {
                tracing::debug!(
                    target: LOG_TARGET,
                    instance_id = self.instance,
                    deployment_id = %scope.id,
                    deployment_name = scope.name.get(),
                    parent_id = scope.parent_id().as_ref().map(tracing::field::display),
                    stage = stage.as_str(),
                    "deployment stage"
                );
            });
        }
    }

    pub(super) fn trace_close_stage(&self, stage: CloseStage) {
        lifecycle_log(|| {
            tracing::debug!(
                target: LOG_TARGET,
                instance_id = self.instance,
                stage = stage.as_str(),
                "close stage"
            );
        });
    }
}
