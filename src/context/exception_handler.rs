use super::{Context, ContextData, ContextId, current_task_id};
use crate::diagnostics::{catch_panic, lifecycle_log, log_drop_failure, log_trace};
use crate::{Result, VertxError};
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, OnceLock};

/// Operation that reported an unhandled failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorSource {
    /// Asynchronous task execution or destruction.
    Task,
    /// Blocking job.
    Blocking,
    /// Deployment construction, startup or cleanup.
    Lifecycle,
    /// EventBus message handling.
    Message,
    /// TCP connection handling.
    Tcp,
}

/// Stage at which a framework operation failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorPhase {
    /// Creating a Verticle or handler future.
    Construct,
    /// Starting a deployment.
    Start,
    /// Polling a task or handler future.
    Poll,
    /// Running a synchronous callback or blocking job.
    Invoke,
    /// Stopping a deployment.
    Stop,
    /// Dropping user state.
    Drop,
}

/// A borrowed snapshot captured at the failure site, independent of sampling.
#[derive(Debug)]
pub struct ExceptionEvent<'a> {
    /// Owning runtime.
    pub instance_id: u64,
    /// Deployment identity, absent for instance work.
    pub deployment_id: Option<crate::DeploymentId>,
    /// Deployment display name at the time of failure.
    pub deployment_name: Option<&'a str>,
    /// Logical execution context.
    pub context_id: ContextId,
    /// Current managed task, when known.
    pub task_id: Option<crate::TaskId>,
    /// Failing operation.
    pub source: ErrorSource,
    /// Stage within the failing operation.
    pub phase: ErrorPhase,
    /// Physical executor and logical context, if on a managed thread.
    pub execution_info: Option<crate::ExecutionInfo>,
    /// Original failure. Use [`VertxError::trace`] for the source position and stack.
    /// Its details may contain sensitive application data.
    pub error: &'a VertxError,
}

pub(crate) type ExceptionHandler = Arc<dyn Fn(&ExceptionEvent<'_>) + Send + Sync>;

#[derive(Default)]
struct Handlers {
    fallback: Option<ExceptionHandler>,
    contexts: HashMap<ContextId, ExceptionHandler>,
}

// A runtime without any custom handlers never allocates or locks a registry.
// The runtime can also release handlers that capture their own instance ContextHandle.
#[derive(Default)]
pub(crate) struct ExceptionHandlers(OnceLock<Mutex<Handlers>>);

impl ExceptionHandlers {
    pub(crate) fn new(fallback: Option<ExceptionHandler>) -> Self {
        match fallback {
            None => Self::default(),
            Some(handler) => Self(OnceLock::from(Mutex::new(Handlers {
                fallback: Some(handler),
                ..Default::default()
            }))),
        }
    }

    fn get(&self, id: ContextId) -> Option<ExceptionHandler> {
        let state = self.0.get()?.lock().ok()?;
        state.contexts.get(&id).or(state.fallback.as_ref()).cloned()
    }

    fn insert(
        &self,
        id: ContextId,
        handler: &ExceptionHandler,
    ) -> Result<Option<ExceptionHandler>> {
        let registry = self.0.get_or_init(Default::default);
        let mut handlers = registry.lock().map_err(|_| VertxError::LockPoisoned {
            component: "exception_handlers",
        })?;
        Ok(handlers.contexts.insert(id, handler.clone()))
    }

    fn remove(&self, id: ContextId) -> Option<ExceptionHandler> {
        self.0
            .get()?
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contexts
            .remove(&id)
    }

    pub(crate) fn finish(&self) -> Vec<VertxError> {
        let Some(registry) = self.0.get() else {
            return Vec::new();
        };
        let state = std::mem::take(
            &mut *registry
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        state
            .contexts
            .into_values()
            .chain(state.fallback)
            .filter_map(|handler| release(handler).err())
            .chain(registry.is_poisoned().then_some(VertxError::LockPoisoned {
                component: "exception_handlers",
            }))
            .collect()
    }
}

fn release(handler: ExceptionHandler) -> Result<()> {
    catch_panic(|| drop(handler))
}

impl Drop for ContextData {
    fn drop(&mut self) {
        // An instance task can finish long before shutdown.
        if *self.has_exception_handler.get_mut()
            && let Some(handler) = self.services.exceptions.remove(self.id)
            && let Err(error) = release(handler)
        {
            log_drop_failure(error, "exception handler destructor panicked");
        }
    }
}

impl Context {
    pub(super) fn set_exception_handler(&self, handler: ExceptionHandler) -> Result<()> {
        self.check_current()?;
        let old = self.scope().with_admission(|_| {
            let old = self.data.services.exceptions.insert(self.id(), &handler)?;
            self.data
                .has_exception_handler
                .store(true, Ordering::Relaxed);
            Ok(old)
        })?;
        old.map_or(Ok(()), release)
    }

    pub(crate) fn remove_exception_handler(&self) -> Result<()> {
        if self
            .data
            .has_exception_handler
            .swap(false, Ordering::Relaxed)
        {
            let old = self.data.services.exceptions.remove(self.id());
            return old.map_or(Ok(()), release);
        }
        Ok(())
    }

    #[cold]
    pub(crate) fn report_error(&self, error: &VertxError, source: ErrorSource, phase: ErrorPhase) {
        let event = ExceptionEvent {
            instance_id: self.diagnostics().instance,
            deployment_id: self.deployment_id(),
            deployment_name: self.data.deployment.as_ref().map(|scope| scope.name.get()),
            context_id: self.id(),
            task_id: current_task_id(),
            source,
            phase,
            execution_info: self.execution_info(),
            error,
        };
        // Snapshot under the lock. Both the callback and its destructor can reenter.
        let handler = self.data.services.exceptions.get(self.id());
        if let Some(handler) = handler {
            let outcome = catch_panic(|| handler(&event));
            if let Err(failure) = release(handler) {
                log_drop_failure(failure, "exception handler destructor panicked");
            }
            match outcome {
                Ok(()) => return,
                Err(failure) => {
                    lifecycle_log(|| {
                        let trace = log_trace(&failure);
                        tracing::error!(
                            context_id = %self.id(),
                            error_kind = failure.kind(),
                            location = trace.map(|t| t.location.as_str()),
                            backtrace = trace.map(tracing::field::display),
                            "exception handler panicked"
                        )
                    });
                }
            }
        }
        lifecycle_log(|| {
            let trace = log_trace(error);
            tracing::error!(
                instance_id = event.instance_id,
                context_id = %self.id(),
                deployment_name = event.deployment_name,
                deployment_id = event.deployment_id.as_ref().map(tracing::field::display),
                task_id = event.task_id.as_ref().map(tracing::field::display),
                ?source,
                ?phase,
                error_kind = error.kind(),
                location = trace.map(|t| t.location.as_str()),
                backtrace = trace.map(tracing::field::display),
                "framework operation failed"
            )
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn poisoned_handlers_fall_back_to_logging_and_release_on_close() {
        let handler: ExceptionHandler = Arc::new(|_| panic!("untrusted handler"));
        let handlers = ExceptionHandlers::new(Some(handler.clone()));
        crate::error::poison(handlers.0.get().unwrap());
        assert!(handlers.get(ContextId(1)).is_none());
        assert!(matches!(
            handlers.insert(ContextId(1), &handler),
            Err(VertxError::LockPoisoned { .. })
        ));
        assert!(matches!(
            handlers.finish().as_slice(),
            [VertxError::LockPoisoned {
                component: "exception_handlers"
            }]
        ));
        assert_eq!(Arc::strong_count(&handler), 1);
    }
}
