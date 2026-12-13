mod builder;
mod deploy;
pub use deploy::DeploymentBuilder;
mod lifecycle;
mod services;
mod shutdown;
mod submission;

pub use builder::{ShutdownOptions, VertxBuilder};

use crate::deployment::DeploymentScope;
use crate::diagnostics::{BlockedThreadChecker, Diagnostics};
use crate::eventloop::EventLoopPool;
use crate::net::TcpListeners;
use crate::scope::WorkScope;
use crate::worker_pool::WorkerPool;
use crate::{DeploymentId, EventBus, Result, TcpServer, VertxError};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;

pub(crate) struct Executors {
    pub event_loops: EventLoopPool,
    pub workers: WorkerPool,
}

pub(crate) struct InstanceServices {
    pub diagnostics: Arc<Diagnostics>,
    pub event_bus: EventBus,
    pub tcp: TcpListeners,
    pub exceptions: crate::context::ExceptionHandlers,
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

impl VertxRuntime {
    /// Creates an instance using default pool sizes and shutdown options.
    /// Returns a construction error after joining any threads created during startup.
    pub fn try_new() -> Result<Self> {
        Self::builder().build()
    }

    /// Starts configuration without creating threads.
    pub fn builder() -> VertxBuilder {
        VertxBuilder::default()
    }

    /// Takes the only application reader of message observation batches.
    /// Returns None if disabled or already taken.
    pub fn take_message_observer(&self) -> Option<crate::eventbus::MessageObservationReceiver> {
        self.vertx.inner.services.event_bus.take_message_observer()
    }

    /// Borrows the service handle. Clone it to move it into a task.
    pub fn vertx(&self) -> &Vertx {
        &self.vertx
    }

    /// Drives an application on the caller's executor and awaits ordinary shutdown.
    /// Dropping the started future requests shutdown. Use wait_closed() to wait again.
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
            let _ = runtime.begin_close();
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
                    crate::diagnostics::lifecycle_log(|| {
                        tracing::error!(error_kind = error.kind(), "shutdown failed during unwind")
                    });
                }
                resume_unwind(panic)
            }
        }
    }

    /// Starts ordinary shutdown immediately. Repeated calls leave the first request in effect.
    /// Await [`Self::wait_closed`] to observe cleanup errors and thread joins.
    pub fn begin_close(&self) -> Result<()> {
        self.begin_close_with_drain(&[], Duration::ZERO)
    }

    /// Requests shutdown immediately, draining the selected services before closing.
    pub fn begin_close_with_drain(&self, services: &[TcpServer], grace: Duration) -> Result<()> {
        self.vertx.inner.begin_close(services, grace)
    }

    /// Starts ordinary shutdown on first poll, then waits for all threads to exit.
    pub fn close(&self) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        self.close_with_drain(&[], Duration::ZERO)
    }

    /// On first poll asks the selected services to drain, then closes the runtime.
    /// The first accepted request wins. Dropping a started wait leaves cleanup running.
    pub fn close_with_drain(
        &self,
        services: &[TcpServer],
        grace: Duration,
    ) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        let inner = self.vertx.inner.clone();
        let services = services.to_vec();
        async move {
            // Reject self-waits before starting shutdown. The waiter checks again on every poll.
            inner.check_close_waiter()?;
            inner.begin_close(&services, grace)?;
            inner.wait_closed().await
        }
    }

    /// Waits for the final shutdown result, even if a request has yet to arrive.
    /// Success means the instance's executor and checker threads have been joined.
    /// Waiting in this instance's Context or on its EventLoop, Worker or checker threads
    /// returns [`VertxError::WouldDeadlock`].
    pub fn wait_closed(&self) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        let inner = self.vertx.inner.clone();
        async move { inner.wait_closed().await }
    }
}

impl Drop for VertxRuntime {
    fn drop(&mut self) {
        // Submission failures are observable through a previously created wait_closed() future.
        let _ = self.begin_close();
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
