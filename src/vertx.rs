mod builder;
mod deploy;
mod lifecycle;
mod services;
mod shutdown;

pub use builder::{ShutdownOptions, VertxBuilder};
pub use services::DispatchTarget;

use crate::context::{Context, ExceptionSlot};
use crate::deployment::DeploymentScope;
use crate::diagnostics::{CloseStage, Diagnostics};
use crate::eventloop::EventLoopPool;
use crate::scope::WorkScope;
use crate::tcp::TcpListeners;
use crate::worker_pool::WorkerPool;
use crate::{DeploymentId, EventBus, Result, VertxError};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

pub(crate) struct Executors {
    pub event_loops: EventLoopPool,
    pub workers: WorkerPool,
}

pub(crate) struct InstanceServices {
    pub diagnostics: Arc<Diagnostics>,
    pub event_bus: EventBus,
    pub tcp: TcpListeners,
    pub exception_handler: ExceptionSlot,
}

pub(crate) struct InstanceLifetime {
    pub scope: Arc<WorkScope>,
    pub shutdown_options: ShutdownOptions,
}

pub(crate) struct VertxInner {
    pub executors: Arc<Executors>,
    pub services: Arc<InstanceServices>,
    pub lifetime: Arc<InstanceLifetime>,
    deployments: Mutex<HashMap<DeploymentId, Arc<DeploymentScope>>>,
    close_result: watch::Sender<Option<Result<()>>>,
}
impl VertxInner {
    fn ensure_open(&self) -> Result<()> {
        if self.lifetime.scope.instance_admission_closed() {
            return Err(VertxError::VertxClosed);
        }
        Ok(())
    }

    pub(crate) fn forget_deployment(&self, id: DeploymentId) {
        let removed = self.deployments.lock().unwrap().remove(&id);
        drop(removed);
    }
}
struct InstanceOwner(Arc<VertxInner>);

impl Drop for InstanceOwner {
    fn drop(&mut self) {
        let _ = self.0.request_close();
    }
}

/// Shared handle to the instance's deployments, executors and local services.
///
/// The last clone of a handle created by the builder requests shutdown when
/// dropped. Handles supplied to Verticle callbacks and [`Self::run_on_context`],
/// including their clones, do not keep the instance running. Use [`Self::close`]
/// or [`Self::wait_closed`] to observe cleanup and thread joins.
#[derive(Clone)]
pub struct Vertx {
    _owner: Option<Arc<InstanceOwner>>,
    pub(crate) inner: Arc<VertxInner>,
}

impl Vertx {
    fn owned(inner: Arc<VertxInner>) -> Self {
        Self {
            _owner: Some(Arc::new(InstanceOwner(inner.clone()))),
            inner,
        }
    }

    fn for_execution(inner: Arc<VertxInner>) -> Self {
        Self {
            _owner: None,
            inner,
        }
    }

    fn with_current_context<T>(&self, inspect: impl FnOnce(Option<&Context>) -> T) -> T {
        Context::with_current(|current| inspect(current.filter(|ctx| ctx.belongs_to(&self.inner))))
    }

    /// Creates an instance using default pool sizes and shutdown options.
    /// Returns a construction error after joining any threads created during startup.
    pub fn try_new() -> Result<Self> {
        Self::builder().build()
    }
    /// Starts configuration without creating threads.
    pub fn builder() -> VertxBuilder {
        VertxBuilder::default()
    }
    /// Samples counters and current operations without dispatching work.
    /// The result is not a globally atomic snapshot.
    pub fn diagnostics(&self) -> crate::DiagnosticsSnapshot {
        let mut snapshot = self.inner.services.diagnostics.snapshot();
        if snapshot.enabled
            && let Some(result) = self.inner.close_result.borrow().as_ref()
        {
            snapshot.close_stage = if result.is_ok() {
                CloseStage::Closed
            } else {
                CloseStage::Failed
            }
            .as_str();
        }
        snapshot
    }
    /// Returns the configured number of EventLoops, each with one OS thread.
    pub fn event_loop_count(&self) -> usize {
        self.inner.executors.event_loops.size()
    }
    /// Returns the number of OS threads shared by Worker futures and blocking jobs.
    pub fn worker_thread_count(&self) -> usize {
        self.inner.executors.workers.threads()
    }
    /// Returns whether business admission has closed.
    /// Cleanup and thread joins may still be in progress. Await [`Self::wait_closed`]
    /// to confirm that all executor threads have exited.
    pub fn is_admission_closed(&self) -> bool {
        self.inner.lifetime.scope.instance_admission_closed()
    }
    /// Sets the fallback exception hook for this instance's managed work.
    /// Returns [`VertxError::VertxClosed`] once shutdown seals the hook.
    pub fn set_exception_handler<F>(&self, handler: F) -> Result<()>
    where
        F: Fn(&VertxError) + Send + Sync + 'static,
    {
        self.inner
            .services
            .exception_handler
            .set(handler)
            .then_some(())
            .ok_or(VertxError::VertxClosed)
    }
    /// Removes the instance-wide fallback exception hook.
    /// Returns [`VertxError::VertxClosed`] once shutdown seals the hook.
    pub fn clear_exception_handler(&self) -> Result<()> {
        self.inner
            .services
            .exception_handler
            .clear()
            .then_some(())
            .ok_or(VertxError::VertxClosed)
    }
}
