use super::{Context, ContextData, ContextId, current_task_id};
use crate::diagnostics::lifecycle_log;
use crate::error::panic_error;
use crate::{Result, VertxError};
use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, OnceLock};

#[derive(Debug, Clone, Copy)]
pub(crate) enum ErrorSource {
    Task,
    Blocking,
    Lifecycle,
    Message,
    Tcp,
}

pub(crate) type ExceptionHandler = Arc<dyn Fn(&VertxError) + Send + Sync>;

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
        let state = self.0.get()?.lock().unwrap();
        state.contexts.get(&id).or(state.fallback.as_ref()).cloned()
    }

    fn insert(&self, id: ContextId, handler: ExceptionHandler) -> Option<ExceptionHandler> {
        let registry = self.0.get_or_init(Default::default);
        registry.lock().unwrap().contexts.insert(id, handler)
    }

    fn remove(&self, id: ContextId) -> Option<ExceptionHandler> {
        self.0.get()?.lock().unwrap().contexts.remove(&id)
    }

    pub(crate) fn finish(&self) -> Vec<VertxError> {
        let Some(registry) = self.0.get() else {
            return Vec::new();
        };
        let state = std::mem::take(&mut *registry.lock().unwrap());
        state
            .contexts
            .into_values()
            .chain(state.fallback)
            .filter_map(|handler| release(handler).err())
            .collect()
    }
}

fn release(handler: ExceptionHandler) -> Result<()> {
    catch_unwind(AssertUnwindSafe(|| drop(handler))).map_err(panic_error)
}

fn log_drop_failure(error: VertxError) {
    lifecycle_log(|| tracing::error!(%error, "exception handler destructor panicked"));
}

impl Drop for ContextData {
    fn drop(&mut self) {
        // An instance task can finish long before shutdown.
        if *self.has_exception_handler.get_mut()
            && let Some(handler) = self.services.exceptions.remove(self.id)
            && let Err(error) = release(handler)
        {
            log_drop_failure(error);
        }
    }
}

impl Context {
    pub(super) fn set_exception_handler(&self, handler: ExceptionHandler) -> Result<()> {
        self.check_current()?;
        let old = self.scope().with_admission(|_| {
            let old = self.data.services.exceptions.insert(self.id(), handler);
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
    pub(crate) fn report_error(&self, error: &VertxError, source: ErrorSource) {
        // Snapshot under the lock. Both the callback and its destructor can reenter.
        let handler = self.data.services.exceptions.get(self.id());
        if let Some(handler) = handler {
            let outcome = catch_unwind(AssertUnwindSafe(|| handler(error)));
            if let Err(failure) = release(handler) {
                log_drop_failure(failure);
            }
            match outcome {
                Ok(()) => return,
                Err(payload) => {
                    let failure = panic_error(payload);
                    lifecycle_log(|| {
                        tracing::error!(
                            context_id = %self.id(), %failure, "exception handler panicked"
                        )
                    });
                }
            }
        }
        lifecycle_log(|| {
            tracing::error!(
                instance_id = self.diagnostics().instance,
                context_id = %self.id(),
                deployment_id = self.deployment_id().as_ref().map(tracing::field::display),
                task_id = current_task_id().as_ref().map(tracing::field::display),
                ?source, error_kind = error.kind(), %error, "framework operation failed"
            )
        });
    }
}
