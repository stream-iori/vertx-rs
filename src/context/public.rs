//! Capability handles for managed execution. The scheduler owns the actual Context.
use super::{Context, ContextData, Target};
use crate::{
    ContextId, Deployment, DeploymentId, EventBus, Result, Vertx, VertxError, task::JoinHandle,
};
use std::{future::Future, marker::PhantomData, rc::Rc, sync::Weak};
use tokio_util::sync::CancellationToken;

/// Access to one EventLoop context. Only the owning thread can use this handle.
///
/// ```compile_fail,E0277
/// fn require_send<T: Send>() {}
/// require_send::<vertx_rs::LocalContext>();
/// ```
pub struct LocalContext {
    pub(crate) ctx: Context,
    vertx: Vertx,
    local: PhantomData<Rc<()>>,
}

/// A managed Worker context. Ordinary task polls are serialized within this context.
///
/// ```compile_fail,E0277
/// fn invalid(ctx: &vertx_rs::WorkerContext) {
///     let value = std::rc::Rc::new(1);
///     ctx.spawn(async move { *value }).unwrap();
/// }
/// ```
/// ```compile_fail,E0599
/// fn invalid(ctx: &vertx_rs::WorkerContext, addr: std::net::SocketAddr) {
///     ctx.listen_tcp(addr);
/// }
/// ```
pub struct WorkerContext {
    pub(crate) ctx: Context,
    vertx: Vertx,
}

/// Cleanup privileges borrowed only while a verticle stops.
///
/// ```compile_fail,E0599
/// fn invalid(ctx: &vertx_rs::StopContext) { ctx.spawn(async {}); }
/// ```
pub struct StopContext(pub(crate) Context);

impl StopContext {
    /// Logical identity of the deployment being stopped.
    pub fn id(&self) -> ContextId {
        self.0.id()
    }
    /// Deployment being stopped.
    pub fn deployment_id(&self) -> DeploymentId {
        self.0.deployment_scope().id
    }
}

impl LocalContext {
    pub(crate) fn new(ctx: Context, vertx: Vertx) -> Self {
        Self {
            ctx,
            vertx,
            local: PhantomData,
        }
    }
    /// Retrieves the currently executing ordinary EventLoop context.
    pub fn try_current() -> Result<Self> {
        let ctx = active_context()?;
        ctx.ensure_current_event_loop_context()?;
        let vertx = Vertx {
            inner: ctx.instance().ok_or(VertxError::VertxClosed)?,
        };
        Ok(Self::new(ctx, vertx))
    }
    /// Defers a future on the same EventLoop. Both future and output may be !Send.
    pub fn spawn<F: Future + 'static>(&self, future: F) -> Result<JoinHandle<F::Output>>
    where
        F::Output: 'static,
    {
        self.ctx
            .spawn_local(async move { Ok(future.await) })
            .map(JoinHandle)
    }
}

impl WorkerContext {
    pub(crate) fn new(ctx: Context, vertx: Vertx) -> Self {
        Self { ctx, vertx }
    }
    /// Retrieves the current ordinary Worker execution, excluding blocking closures.
    pub fn try_current() -> Result<Self> {
        let ctx = active_context()?;
        ctx.ensure_accepting_work()?;
        if !matches!(ctx.data.target, Target::Worker { .. }) {
            return Err(VertxError::ContextMismatch);
        }
        let vertx = Vertx {
            inner: ctx.instance().ok_or(VertxError::VertxClosed)?,
        };
        Ok(Self::new(ctx, vertx))
    }
    /// Schedules a Send task on this Worker's logical context.
    pub fn spawn<F>(&self, future: F) -> Result<JoinHandle<F::Output>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.ctx.check_current()?;
        self.ctx.submit(future)
    }
}

fn active_context() -> Result<Context> {
    Context::current()
        .filter(|ctx| !ctx.cleanup && !super::blocking::is_blocking())
        .ok_or(VertxError::ContextMismatch)
}

impl Context {
    pub(crate) fn check_current(&self) -> Result<()> {
        self.ensure_accepting_work()?;
        if !active_context()?.same(self) {
            return Err(VertxError::ContextMismatch);
        }
        Ok(())
    }

    pub(crate) fn submit<F>(&self, future: F) -> Result<JoinHandle<F::Output>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.spawn(async move { Ok(future.await) }).map(JoinHandle)
    }
}

macro_rules! context_methods {
    ($ty:ty) => {
        impl $ty {
            /// This execution's logical identity.
            pub fn id(&self) -> ContextId {
                self.ctx.id()
            }
            /// Owner of this execution, absent for instance tasks.
            pub fn deployment_id(&self) -> Option<DeploymentId> {
                self.ctx.deployment_id()
            }
            /// Handle to this deployment, if any.
            pub fn deployment(&self) -> Option<Deployment> {
                self.ctx.deployment()
            }
            /// Installs or replaces this Context's synchronous exception handler.
            /// Call from the owning Context. The callback runs on the failing thread,
            /// including Workers for blocking jobs, so it must be short and nonblocking.
            /// It overrides the [instance default](crate::runtime::Builder::exception_handler).
            /// A previously running handler may still finish after replacement.
            /// Returns an error for a different or stopping context. A destructor
            /// panic from the retired callback is returned after the change takes effect.
            pub fn set_exception_handler(
                &self,
                handler: impl Fn(&VertxError) + Send + Sync + 'static,
            ) -> Result<()> {
                self.ctx.set_exception_handler(std::sync::Arc::new(handler))
            }
            /// Restores the instance default, or structured logging if none is set.
            /// Has the same context and cleanup rules as [`Self::set_exception_handler`].
            pub fn clear_exception_handler(&self) -> Result<()> {
                self.ctx.check_current()?;
                self.ctx.remove_exception_handler()
            }
            /// Explicit access to independent, instance-level services.
            pub fn vertx(&self) -> &Vertx {
                &self.vertx
            }
            /// A shareable, send-side message bus.
            pub fn event_bus(&self) -> EventBus {
                self.vertx.event_bus()
            }
            /// Captures this execution target for later submissions from any thread.
            pub fn scope(&self) -> TaskScope {
                TaskScope::new(self.ctx.clone())
            }
            /// Resolves when this context's owner requests stop.
            pub fn stopping(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
                self.ctx.scope().cancel.clone().cancelled_owned()
            }
            /// Whether cooperative shutdown has started.
            pub fn is_stopping(&self) -> bool {
                self.ctx.scope().cancel.is_cancelled()
            }
            /// Runs a cancellation-safe operation, giving stop precedence on ties.
            pub fn until_stopping<F: Future>(
                &self,
                future: F,
            ) -> impl Future<Output = Option<F::Output>> + use<F> {
                until_stop(self.stopping(), future)
            }
        }
    };
}
context_methods!(LocalContext);
context_methods!(WorkerContext);

pub(crate) async fn until_stop<F: Future>(
    stop: impl Future<Output = ()>,
    future: F,
) -> Option<F::Output> {
    tokio::select! {biased; _=stop=>None,value=future=>Some(value)}
}

/// Transferable task destination. Cloning does not create a new context or extend a deployment.
///
/// ```compile_fail,E0277
/// fn invalid(scope: &vertx_rs::task::TaskScope) {
///     scope.spawn(async { std::rc::Rc::new(1) }).unwrap();
/// }
/// ```
#[derive(Clone)]
pub struct TaskScope {
    target: ScopeTarget,
    cancel: CancellationToken,
    id: ContextId,
}
#[derive(Clone)]
enum ScopeTarget {
    Instance(Context),
    Deployment(DeploymentId, Weak<ContextData>),
}

impl TaskScope {
    pub(crate) fn new(ctx: Context) -> Self {
        let id = ctx.id();
        let cancel = ctx.scope().cancel.clone();
        let target = match ctx.deployment_id() {
            Some(id) => ScopeTarget::Deployment(id, ctx.downgrade()),
            None => ScopeTarget::Instance(ctx),
        };
        Self { target, cancel, id }
    }
    pub(crate) fn resolve(&self) -> Result<Context> {
        match &self.target {
            ScopeTarget::Instance(ctx) => Ok(ctx.clone()),
            ScopeTarget::Deployment(id, weak) => weak
                .upgrade()
                .map(Context::from_data)
                .ok_or(VertxError::DeploymentTerminated(*id)),
        }
    }
    /// Captured logical identity.
    pub fn id(&self) -> ContextId {
        self.id
    }
    /// Captured deployment, if any.
    pub fn deployment_id(&self) -> Option<DeploymentId> {
        match self.target {
            ScopeTarget::Instance(_) => None,
            ScopeTarget::Deployment(id, _) => Some(id),
        }
    }
    /// Queues a task on the captured context, without selecting another EventLoop.
    pub fn spawn<F>(&self, future: F) -> Result<JoinHandle<F::Output>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.resolve()?.submit(future)
    }
    /// Runs a cancellation-safe operation until the captured scope stops.
    pub fn until_stopping<F: Future>(
        &self,
        future: F,
    ) -> impl Future<Output = Option<F::Output>> + use<F> {
        until_stop(self.stopping(), future)
    }
    /// Whether this scope is stopping.
    pub fn is_stopping(&self) -> bool {
        self.cancel.is_cancelled()
    }
    /// Waits for this scope to begin stopping.
    pub fn stopping(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        self.cancel.clone().cancelled_owned()
    }
}
