//! Capability handles for managed execution. The scheduler owns the actual Context.
use super::{Context, ContextData, Target};
use crate::task::TaskHandle;
use crate::{ContextId, Deployment, DeploymentId, EventBus, Result, Vertx, VertxError};
use std::future::Future;
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::Weak;
use tokio_util::sync::CancellationToken;

/// Access to one EventLoop context. Only the owning thread can use this handle.
///
/// ```compile_fail,E0277
/// fn require_send<T: Send>() {}
/// require_send::<vertx_rs::EventLoopContext>();
/// ```
pub struct EventLoopContext {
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

impl EventLoopContext {
    pub(crate) fn new(ctx: Context, vertx: Vertx) -> Self {
        Self {
            ctx,
            vertx,
            local: PhantomData,
        }
    }

    /// Retrieves the currently executing ordinary EventLoop context.
    pub fn try_current() -> Result<Self> {
        let ctx = Context::active()?;
        ctx.ensure_current_event_loop_context()?;
        let vertx = Vertx {
            inner: ctx.instance().ok_or(VertxError::VertxClosed)?,
        };
        Ok(Self::new(ctx, vertx))
    }

    /// Returns the shared bus with support for non-Send handlers on an EventLoop.
    /// Sending works from any thread. Registration binds to the calling Context.
    pub fn event_bus(&self) -> crate::eventbus::EventLoopBus {
        crate::eventbus::EventLoopBus::new(self.vertx.event_bus())
    }

    /// Defers a future on the same EventLoop. Both future and output may be !Send.
    pub fn spawn<F: Future + 'static>(&self, future: F) -> Result<TaskHandle<F::Output>>
    where
        F::Output: 'static,
    {
        self.ctx
            .spawn_local(async move { Ok(future.await) })
            .map(TaskHandle)
    }
}

impl WorkerContext {
    pub(crate) fn new(ctx: Context, vertx: Vertx) -> Self {
        Self { ctx, vertx }
    }

    /// Retrieves the current ordinary Worker execution, excluding blocking closures.
    pub fn try_current() -> Result<Self> {
        let ctx = Context::active()?;
        ctx.ensure_accepting_work()?;
        if !matches!(ctx.data.target, Target::Worker { .. }) {
            return Err(VertxError::ContextMismatch);
        }
        let vertx = Vertx {
            inner: ctx.instance().ok_or(VertxError::VertxClosed)?,
        };
        Ok(Self::new(ctx, vertx))
    }

    /// Returns the shared bus. Callbacks and their futures must be Send.
    /// Registration binds to the calling managed Context of this instance.
    ///
    /// ```compile_fail
    /// use vertx_rs::{WorkerContext, Result, eventbus::MessageAddress};
    /// fn invalid(ctx: &WorkerContext) -> Result<()> {
    ///     let value = std::rc::Rc::new(1);
    ///     ctx.event_bus().consumer(&MessageAddress::<()>::new("work"))?.register(move |_| {
    ///         println!("{value}");
    ///         Ok(())
    ///     })?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// ```compile_fail
    /// use vertx_rs::{WorkerContext, Result, eventbus::MessageAddress};
    /// fn invalid(ctx: &WorkerContext) -> Result<()> {
    ///     ctx.event_bus().consumer(&MessageAddress::<()>::new("work"))?.register(|_| async {
    ///         let value = std::rc::Rc::new(1);
    ///         tokio::task::yield_now().await;
    ///         println!("{value}");
    ///         Ok(())
    ///     })?;
    ///     Ok(())
    /// }
    /// ```
    pub fn event_bus(&self) -> EventBus {
        self.vertx.event_bus()
    }

    /// Schedules a Send task on this Worker's logical context.
    pub fn spawn<F>(&self, future: F) -> Result<TaskHandle<F::Output>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.ctx.check_current()?;
        self.ctx.submit(future)
    }
}

macro_rules! impl_common_context_methods {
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
            /// including blocking pool threads, so it must be short and nonblocking.
            /// It overrides the [instance default](crate::runtime::VertxBuilder::exception_handler).
            /// A previously running handler may still finish after replacement.
            /// Returns an error for a different or stopping context. A destructor
            /// panic from the retired callback is returned after the change takes effect.
            pub fn set_exception_handler(
                &self,
                handler: impl Fn(&crate::diagnostics::ExceptionEvent<'_>) + Send + Sync + 'static,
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

            /// Returns a cloneable handle for submitting Send tasks to this Context from any thread.
            /// The handle keeps the same identity and does not extend the deployment.
            pub fn handle(&self) -> ContextHandle {
                ContextHandle::new(self.ctx.clone())
            }

            /// Resolves when this context's owner requests stop.
            pub fn wait_for_stop_signal(
                &self,
            ) -> impl Future<Output = ()> + Send + 'static + use<> {
                self.ctx.scope().cancel.clone().cancelled_owned()
            }

            /// Whether cooperative shutdown has started.
            pub fn is_stopping(&self) -> bool {
                self.ctx.scope().cancel.is_cancelled()
            }

            /// Runs a cancellation-safe operation, giving stop precedence on ties.
            pub fn run_until_stopping<F: Future>(
                &self,
                future: F,
            ) -> impl Future<Output = Option<F::Output>> + use<F> {
                until_stop(self.wait_for_stop_signal(), future)
            }
        }
    };
}
impl_common_context_methods!(EventLoopContext);
impl_common_context_methods!(WorkerContext);

pub(crate) async fn until_stop<F: Future>(
    stop: impl Future<Output = ()>,
    future: F,
) -> Option<F::Output> {
    tokio::select! {
        biased;
        _ = stop => None,
        value = future => Some(value),
    }
}

/// A cloneable handle for submitting work to one logical Context from any thread.
///
/// [`EventLoopContext::handle`] and [`WorkerContext::handle`] reuse the original
/// Context. [`Vertx::new_context`] creates an independent instance-level Context.
/// Clones share the target and stop signal. Dropping a handle does not stop
/// existing tasks, and retaining one does not keep a deployment alive.
///
/// ```
/// use vertx_rs::{ContextHandle, EventLoopContext, Result};
///
/// fn capture(ctx: &EventLoopContext) -> Result<ContextHandle> {
///     let context_handle = ctx.handle();
///     assert_eq!(context_handle.id(), ctx.id());
///     context_handle.spawn(async { tokio::task::yield_now().await })?;
///     Ok(context_handle)
/// }
/// ```
///
/// Both the submitted future and its output must be Send, even for an EventLoop.
/// Use [`EventLoopContext::spawn`] directly for non-Send tasks.
///
/// ```compile_fail,E0277
/// fn invalid(context_handle: &vertx_rs::ContextHandle) {
///     context_handle.spawn(async { std::rc::Rc::new(1) }).unwrap();
/// }
/// ```
#[derive(Clone)]
pub struct ContextHandle {
    target: HandleTarget,
    cancel: CancellationToken,
    id: ContextId,
}

#[derive(Clone)]
enum HandleTarget {
    Instance(Context),
    Deployment(DeploymentId, Weak<ContextData>),
}

impl ContextHandle {
    /// Returns the current EventLoop or Worker handle without creating a Context.
    /// Unmanaged tasks, blocking jobs and stop callbacks return
    /// [`VertxError::ContextMismatch`]. A stopping owner rejects new work.
    pub fn try_current() -> Result<Self> {
        let ctx = Context::active()?;
        ctx.ensure_accepting_work()?;
        Ok(Self::new(ctx))
    }

    pub(crate) fn new(ctx: Context) -> Self {
        let id = ctx.id();
        let cancel = ctx.scope().cancel.clone();
        let target = match ctx.deployment_id() {
            Some(id) => HandleTarget::Deployment(id, ctx.downgrade()),
            None => HandleTarget::Instance(ctx),
        };
        Self { target, cancel, id }
    }

    pub(crate) fn resolve(&self) -> Result<Context> {
        match &self.target {
            HandleTarget::Instance(ctx) => Ok(ctx.clone()),
            HandleTarget::Deployment(id, weak) => weak
                .upgrade()
                .map(Context::from_data)
                .ok_or(VertxError::DeploymentUnavailable(*id)),
        }
    }

    /// Captured logical identity.
    pub fn id(&self) -> ContextId {
        self.id
    }

    /// Captured deployment, if any.
    pub fn deployment_id(&self) -> Option<DeploymentId> {
        match self.target {
            HandleTarget::Instance(_) => None,
            HandleTarget::Deployment(id, _) => Some(id),
        }
    }

    /// Queues a task on this Context. An EventLoop keeps its thread, while a Worker
    /// may resume on a different thread in the same pool.
    /// Returns [`VertxError::DeploymentUnavailable`] after the deployment stops.
    pub fn spawn<F>(&self, future: F) -> Result<TaskHandle<F::Output>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.resolve()?.submit(future)
    }

    /// Runs a cancellation-safe operation until the captured scope stops.
    pub fn run_until_stopping<F: Future>(
        &self,
        future: F,
    ) -> impl Future<Output = Option<F::Output>> + use<F> {
        until_stop(self.wait_for_stop_signal(), future)
    }

    /// Whether this scope is stopping.
    pub fn is_stopping(&self) -> bool {
        self.cancel.is_cancelled()
    }

    /// Waits for this scope to begin stopping.
    pub fn wait_for_stop_signal(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        self.cancel.clone().cancelled_owned()
    }
}
