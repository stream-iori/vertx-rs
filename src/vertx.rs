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
use crate::{DeploymentId, EventBus, Result, TcpServer};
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

/// A single Vertx instance, shared by all its clones and deployed contexts.
///
/// The application chooses when to deploy work and must explicitly await
/// [`Self::close`] or [`Self::close_with_drain`], including on error paths.
/// Dropping a handle releases only that reference. Active deployments and
/// tasks may retain the instance. Closing from any clone shuts down all of them.
///
/// Tasks started with [`Self::spawn`] belong to the instance. Use the
/// deployment's context for work that should end when the deployment stops.
#[derive(Clone)]
#[must_use = "keep the instance and explicitly await vertx.close()"]
pub struct Vertx {
    pub(crate) inner: Arc<VertxInner>,
}

impl Vertx {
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
        self.inner.services.event_bus.take_message_observer()
    }

    /// Starts ordinary shutdown immediately. Repeated calls leave the first request in effect.
    /// Await [`Self::wait_closed`] to observe cleanup errors and thread joins.
    pub fn begin_close(&self) -> Result<()> {
        self.begin_close_with_drain(&[], Duration::ZERO)
    }

    /// Requests shutdown immediately, draining the selected services before closing.
    pub fn begin_close_with_drain(&self, services: &[TcpServer], grace: Duration) -> Result<()> {
        self.inner.begin_close(services, grace)
    }

    /// Starts ordinary shutdown on first poll, then waits for all threads to exit.
    /// Dropping a started wait leaves cleanup running. Use [`Self::wait_closed`]
    /// to observe the result. A self-wait returns [`crate::VertxError::WouldDeadlock`]
    /// before requesting shutdown.
    pub fn close(&self) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        self.close_with_drain(&[], Duration::ZERO)
    }

    /// On first poll asks the selected services to drain, then closes the instance.
    /// The first accepted request wins. Dropping a started wait leaves cleanup running.
    pub fn close_with_drain(
        &self,
        services: &[TcpServer],
        grace: Duration,
    ) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        let inner = self.inner.clone();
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
    /// returns [`crate::VertxError::WouldDeadlock`].
    pub fn wait_closed(&self) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        let inner = self.inner.clone();
        async move { inner.wait_closed().await }
    }
}
