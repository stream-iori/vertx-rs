mod blocking;
mod current;
mod exception_handler;
mod future;
mod public;
mod spawn;

pub use blocking::BlockingExecutor;
pub(crate) use current::{
    ThreadIdentity, current_task_id, enter_task, enter_thread, thread_identity,
};
pub use exception_handler::{ErrorPhase, ErrorSource, ExceptionEvent};
pub(crate) use exception_handler::{ExceptionHandler, ExceptionHandlers};
pub(crate) use future::TaskResult;
pub(crate) use public::until_stop;
pub use public::{ContextHandle, EventLoopContext, StopContext, WorkerContext};

use crate::deployment::DeploymentScope;
use crate::diagnostics::Diagnostics;
use crate::eventloop::EventLoopId;
use crate::net::TcpListeners;
use crate::scope::{ResourceId, WorkScope};
use crate::vertx::{Executors, InstanceLifetime, InstanceServices, VertxInner};
use crate::{Deployment, DeploymentId, EventBus, Result, ShutdownOptions, VertxError};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};

pub(crate) struct ContextData {
    id: ContextId,
    target: Target,
    executors: Arc<Executors>,
    services: Arc<InstanceServices>,
    lifetime: Arc<InstanceLifetime>,
    deployment: Option<Arc<DeploymentScope>>,
    group_id: Option<ResourceId>,
    vertx: Weak<VertxInner>,
    has_exception_handler: AtomicBool,
}

enum Target {
    EventLoop(EventLoopId),
    Worker {
        driver: tokio::runtime::Handle,
        execution_gate: std::sync::Mutex<()>,
    },
}

/// Logical execution context. Its kind is independent of the physical thread
/// used by `spawn_blocking`. Framework tasks restore it for each poll.
#[derive(Clone)]
pub(crate) struct Context {
    data: Arc<ContextData>,
    cleanup: bool,
}

/// Stable process-unique logical execution identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ContextId(pub(crate) u64);

impl std::fmt::Display for ContextId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "context#{}", self.0)
    }
}

static NEXT_CONTEXT: AtomicU64 = AtomicU64::new(1);

impl Context {
    /// Returns the process-unique identity shared by this Context's clones.
    pub fn id(&self) -> ContextId {
        self.data.id
    }

    fn new(
        target: Target,
        vertx: &Arc<VertxInner>,
        deployment: Option<Arc<DeploymentScope>>,
        group_id: Option<ResourceId>,
    ) -> Self {
        Self {
            data: Arc::new(ContextData {
                id: ContextId(NEXT_CONTEXT.fetch_add(1, Ordering::Relaxed)),
                target,
                executors: vertx.executors.clone(),
                services: vertx.services.clone(),
                lifetime: vertx.lifetime.clone(),
                deployment,
                group_id,
                vertx: Arc::downgrade(vertx),
                has_exception_handler: AtomicBool::new(false),
            }),
            cleanup: false,
        }
    }

    pub(crate) fn new_event_loop(
        id: EventLoopId,
        vertx: &Arc<VertxInner>,
        deployment: Option<Arc<DeploymentScope>>,
        group_id: Option<ResourceId>,
    ) -> Self {
        Self::new(Target::EventLoop(id), vertx, deployment, group_id)
    }

    pub(crate) fn new_worker(vertx: &Arc<VertxInner>, scope: Arc<DeploymentScope>) -> Self {
        let loops = &vertx.executors.event_loops;
        Self::new(
            Target::Worker {
                driver: loops.driver(loops.pick()),
                execution_gate: std::sync::Mutex::new(()),
            },
            vertx,
            Some(scope),
            None,
        )
    }

    pub(crate) fn scope(&self) -> &Arc<WorkScope> {
        self.data
            .deployment
            .as_ref()
            .map_or(&self.data.lifetime.scope, |scope| &scope.work)
    }

    pub(crate) fn group_id(&self) -> Option<ResourceId> {
        self.data.group_id
    }

    pub(crate) fn deployment_scope(&self) -> &DeploymentScope {
        self.data.deployment.as_deref().expect("deployment context")
    }

    pub(crate) fn deployment(&self) -> Option<Deployment> {
        self.data
            .deployment
            .as_ref()
            .map(|scope| scope.handle(self))
    }

    pub(crate) fn from_data(data: Arc<ContextData>) -> Self {
        Self {
            data,
            cleanup: false,
        }
    }

    pub(crate) fn downgrade(&self) -> Weak<ContextData> {
        Arc::downgrade(&self.data)
    }

    pub(crate) fn diagnostics(&self) -> &Arc<Diagnostics> {
        &self.data.services.diagnostics
    }

    pub(crate) fn tcp_listeners(&self) -> &TcpListeners {
        &self.data.services.tcp
    }

    pub(crate) fn instance_event_bus(&self) -> &EventBus {
        &self.data.services.event_bus
    }

    pub(crate) fn shutdown_options(&self) -> ShutdownOptions {
        self.data.lifetime.shutdown_options
    }

    pub(crate) fn instance_admission_closed(&self) -> bool {
        self.scope().instance_admission_closed()
    }

    pub(crate) fn belongs_to(&self, vertx: &Arc<VertxInner>) -> bool {
        std::ptr::eq(self.data.vertx.as_ptr(), Arc::as_ptr(vertx))
    }

    pub(crate) fn for_stop(&self) -> Self {
        let mut c = self.clone();
        c.cleanup = true;
        c
    }

    pub(crate) fn event_loop_id(&self) -> Option<EventLoopId> {
        match self.data.target {
            Target::EventLoop(id) => Some(id),
            Target::Worker { .. } => None,
        }
    }

    pub(crate) fn deployment_id(&self) -> Option<DeploymentId> {
        self.data.deployment.as_ref().map(|scope| scope.id)
    }

    pub(crate) fn is_deployment_or_direct_child(&self, id: DeploymentId) -> bool {
        self.data
            .deployment
            .as_ref()
            .is_some_and(|scope| scope.id == id || scope.parent_id() == Some(id))
    }

    pub(crate) fn instance(&self) -> Option<Arc<VertxInner>> {
        self.data.vertx.upgrade()
    }

    pub(crate) fn same(&self, other: &Context) -> bool {
        Arc::ptr_eq(&self.data, &other.data)
    }

    pub(crate) fn ensure_accepting_work(&self) -> Result<()> {
        self.scope().ensure_open()
    }

    pub(crate) fn is_expected_cancellation(&self, error: &VertxError) -> bool {
        // A TaskCancelled returned by user code can belong to a child.
        // Executor aborts bypass the callback's Result entirely.
        matches!(error, VertxError::DeploymentUnavailable(id) if Some(*id) == self.deployment_id() && self.scope().cancel.is_cancelled())
            || matches!(error, VertxError::VertxClosed if self.instance_admission_closed())
    }
}

#[cfg(test)]
mod tests;
