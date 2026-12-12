mod builder;
mod deploy;
mod lifecycle;
mod services;
mod shutdown;

pub use builder::{Builder, ShutdownOptions};

use crate::context::Context;
use crate::deployment::DeploymentScope;
use crate::diagnostics::{BlockedThreadChecker, CloseStage, Diagnostics};
use crate::eventloop::EventLoopPool;
use crate::net::TcpListeners;
use crate::scope::WorkScope;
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
    pub errors: crate::diagnostics::ErrorEvents,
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
    blocked_thread_checker: Mutex<Option<BlockedThreadChecker>>,
}

impl VertxInner {
    pub(crate) fn forget_deployment(&self, id: DeploymentId) {
        let removed = self.deployments.lock().unwrap().remove(&id);
        drop(removed);
    }
}

/// Application owner of a single instance and its executor threads.
///
/// Keep the runtime alive for the full application lifetime. Dropping it
/// requests shutdown even if services retain handles. Await [`Self::close`]
/// to observe errors and wait for thread joins.
///
/// ```compile_fail,E0277
/// use vertx_rs::VertxRuntime;
/// fn require_clone<T: Clone>() {}
/// require_clone::<VertxRuntime>();
/// ```
#[must_use = "dropping the runtime requests shutdown"]
pub struct VertxRuntime {
    vertx: Vertx,
}

impl Drop for VertxRuntime {
    fn drop(&mut self) {
        // Submission failures are observable through a previously created closed() future.
        let _ = self.vertx.inner.request_close();
    }
}

impl VertxRuntime {
    /// Creates an instance using default pool sizes and shutdown options.
    /// Returns a construction error after joining any threads created during startup.
    pub fn try_new() -> Result<Self> {
        Self::builder().build()
    }

    /// Starts configuration without creating threads.
    pub fn builder() -> Builder {
        Builder::default()
    }

    /// Takes the only application reader of message observation batches.
    /// Returns None if disabled or already taken.
    pub fn take_message_traces(&self) -> Option<crate::eventbus::MessageTraceReceiver> {
        self.vertx.inner.services.event_bus.take_message_traces()
    }

    /// Borrows the service handle. Clone it to move it into a task.
    pub fn vertx(&self) -> &Vertx {
        &self.vertx
    }

    /// Takes the single bounded error stream. None if disabled or already taken.
    pub fn take_error_events(&self) -> Option<crate::diagnostics::ErrorEventReceiver> {
        self.vertx.inner.services.errors.take()
    }
}

/// Cloneable instance services. A task spawned here belongs to the instance,
/// even from a deployment. Use the deployment's context for work that should
/// end when that deployment stops. Holding a handle does not
/// delay shutdown. Only the [`VertxRuntime`] owner controls instance shutdown.
///
/// ```compile_fail,E0599
/// use vertx_rs::Vertx;
/// fn stop_instance(services: &Vertx) {
///     drop(services.close());
/// }
/// ```
#[derive(Clone)]
pub struct Vertx {
    pub(crate) inner: Arc<VertxInner>,
}

impl Vertx {
    fn with_current_context<T>(&self, inspect: impl FnOnce(Option<&Context>) -> T) -> T {
        Context::with_current(|current| inspect(current.filter(|ctx| ctx.belongs_to(&self.inner))))
    }

    /// Samples counters and current operations without dispatching work.
    /// The result is not a globally atomic snapshot.
    pub fn diagnostics(&self) -> crate::DiagnosticsSnapshot {
        let mut snapshot = self.inner.services.diagnostics.snapshot();
        snapshot.dropped_error_events = self.inner.services.errors.lost();
        if snapshot.enabled
            && let Some(result) = self.inner.close_result.borrow().as_ref()
        {
            snapshot.close_stage = if result.is_ok() {
                CloseStage::Closed
            } else {
                CloseStage::Failed
            };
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
    /// Cleanup and thread joins may still be in progress. Await [`VertxRuntime::closed`]
    /// to confirm that all executor threads have exited.
    pub fn is_admission_closed(&self) -> bool {
        self.inner.lifetime.scope.instance_admission_closed()
    }
}

impl VertxRuntime {
    /// Drives an application on the caller's executor and awaits ordinary shutdown.
    /// Dropping the started future requests shutdown. Use closed() to wait again.
    /// For a selected TCP drain use close_with_drain directly instead.
    pub async fn run<T>(
        &mut self,
        app: impl for<'a> AsyncFnOnce(&'a Vertx) -> Result<T>,
    ) -> Result<T> {
        use futures::FutureExt;
        use std::{
            mem::DropGuard,
            panic::{AssertUnwindSafe, resume_unwind},
        };
        self.vertx.inner.lifetime.scope.ensure_open()?;
        let cancel = DropGuard::new(&*self, |runtime| {
            let _ = runtime.request_close();
        });
        let outcome = AssertUnwindSafe(async { app(&self.vertx).await })
            .catch_unwind()
            .await;
        let closed = self.close().await;
        DropGuard::dismiss(cancel);
        match (outcome, closed) {
            (Ok(Ok(value)), Ok(())) => Ok(value),
            (Ok(Err(cause)), Err(error)) => Err(VertxError::LifecycleFailed {
                cause: Box::new(cause),
                cleanup: vec![error],
            }),
            (Ok(Err(error)), Ok(())) | (Ok(Ok(_)), Err(error)) => Err(error),
            (Err(panic), result) => {
                if let Err(error) = result {
                    crate::diagnostics::lifecycle_log(
                        || tracing::error!(%error,"shutdown failed during unwind"),
                    );
                }
                resume_unwind(panic)
            }
        }
    }
}
