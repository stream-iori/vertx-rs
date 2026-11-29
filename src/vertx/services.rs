use super::Vertx;
use crate::context::Context;
use crate::scope::WorkScope;
use crate::{
    Deployment, EventBus, Periodic, Result, TaskHandle, TcpConnection, TcpIncoming, TcpServer,
    TcpServerOptions, Timer, VertxError,
};
use std::future::Future;
use std::mem::DropGuard;
use std::net::SocketAddr;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Selects the execution context and scope used for dispatch.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DispatchTarget {
    /// Inherits the current context of this instance if present.
    /// Otherwise, dispatches to an instance-level EventLoop context.
    #[default]
    CurrentOrInstance,
    /// Dispatches to a fresh instance-level EventLoop context.
    /// A caller from this instance's deployment must still be admitted there.
    Instance,
}

impl Vertx {
    fn instance_event_loop_context(&self) -> Context {
        let id = self.inner.executors.event_loops.pick();
        Context::new_event_loop(id, &self.inner, None)
    }

    fn execution_context(&self) -> Context {
        self.with_current_context(|current| current.cloned())
            .unwrap_or_else(|| self.instance_event_loop_context())
    }

    fn current_context(&self) -> Result<Context> {
        self.with_current_context(|current| current.cloned().ok_or(VertxError::ContextMismatch))
    }

    fn event_loop_context(&self) -> Result<Context> {
        let ctx = self.current_context()?;
        ctx.ensure_current_event_loop_context()?;
        Ok(ctx)
    }

    fn with_work_scope<T>(&self, inspect: impl FnOnce(&WorkScope) -> T) -> T {
        self.with_current_context(|current| {
            let scope = current.map_or(&self.inner.lifetime.scope, Context::scope);
            inspect(scope)
        })
    }

    /// Clones this instance's EventBus handle. Bus operations check admission,
    /// and consumer ownership is set at registration.
    pub fn event_bus(&self) -> EventBus {
        self.inner.services.event_bus.clone()
    }

    /// Returns the deployment of this instance currently running the caller.
    /// Returns `None` for instance-level work and calls from other instances
    /// or outside managed execution.
    pub fn current_deployment(&self) -> Option<Deployment> {
        self.with_current_context(|current| current.and_then(Context::deployment))
    }

    /// Queues work on this instance and supplies its handle to the callback.
    /// The task inherits the scope and executor of this instance's current
    /// execution when present. Other callers submit instance-level work to an
    /// EventLoop. The callback runs on the first poll of the admitted task.
    /// Dropping the result handle detaches the waiter.
    ///
    /// ```
    /// use vertx_rs::{Result, Vertx};
    ///
    /// async fn dispatch(vertx: &Vertx) -> Result<()> {
    ///     vertx.run_on_context(|vertx| async move {
    ///         let _bus = vertx.event_bus();
    ///         Ok(())
    ///     })?.await
    /// }
    /// ```
    ///
    /// ```compile_fail,E0277
    /// use std::rc::Rc;
    /// use vertx_rs::Vertx;
    ///
    /// fn dispatch(vertx: &Vertx) {
    ///     let local = Rc::new(42);
    ///     let _ = vertx.run_on_context(move |_| async move { Ok(*local) });
    /// }
    /// ```
    pub fn run_on_context<F, Fut, T>(&self, callback: F) -> Result<TaskHandle<T>>
    where
        F: FnOnce(Vertx) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        self.run_on_context_with(DispatchTarget::default(), callback)
    }

    /// Queues work on the selected context and supplies this instance's handle.
    /// Instance-level tasks are tracked by the instance until they finish or
    /// it closes. Dispatch from a stopping deployment of this instance returns
    /// [`VertxError::DeploymentTerminated`] while instance admission is open.
    /// The callback runs on the first poll of the admitted task.
    pub fn run_on_context_with<F, Fut, T>(
        &self,
        target: DispatchTarget,
        callback: F,
    ) -> Result<TaskHandle<T>>
    where
        F: FnOnce(Vertx) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        let ctx = match target {
            DispatchTarget::CurrentOrInstance => self.execution_context(),
            DispatchTarget::Instance => {
                self.with_current_context(|current| -> Result<()> {
                    if let Some(ctx) = current.filter(|ctx| ctx.deployment_id().is_some()) {
                        ctx.scope().ensure_open()?;
                    }
                    Ok(())
                })?;
                self.instance_event_loop_context()
            }
        };
        let vertx = Self::for_execution(self.inner.clone());
        ctx.spawn(async move { callback(vertx).await })
    }

    /// Queues a local future on the current scope's EventLoop. Both the future
    /// and its result may hold non-Send values. Returns [`VertxError::ContextMismatch`]
    /// outside this instance's current execution on its owning EventLoop thread.
    pub fn spawn_local<F, T>(&self, future: F) -> Result<TaskHandle<T>>
    where
        F: Future<Output = Result<T>> + 'static,
        T: 'static,
    {
        self.current_context()?.spawn_local(future)
    }

    /// Waits for a delay measured from this call. Stopping the owning scope
    /// returns [`VertxError::TimerCancelled`]. Polling requires a Tokio time driver.
    pub fn sleep(
        &self,
        delay: Duration,
    ) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        let timer = self.timer(delay);
        async move { timer?.await }
    }

    /// Creates a one-shot timer. The deadline starts at this call, and stopping
    /// the owning scope cancels the timer. Polling requires a Tokio time driver.
    pub fn timer(&self, delay: Duration) -> Result<Timer> {
        let cancel = self.with_work_scope(timer_cancellation)?;
        Timer::new(delay, cancel)
    }

    /// Creates a periodic timer with Skip policy. The first deadline is measured
    /// from this call. The period must be positive.
    pub fn periodic(&self, initial_delay: Duration, period: Duration) -> Result<Periodic> {
        let cancel = self.with_work_scope(timer_cancellation)?;
        Periodic::new(initial_delay, period, cancel)
    }

    /// Runs a closure on the Worker pool, FIFO per source execution.
    /// Independent external calls each have their own source.
    /// Already-started work finishes if the waiter is dropped. First polling
    /// an ordered call from an ordered closure of the same source, or first
    /// polling from a blocking closure occupying this pool's only Worker,
    /// returns [`VertxError::WouldDeadlock`].
    pub fn execute_blocking<F, T>(
        &self,
        operation: F,
    ) -> impl Future<Output = Result<T>> + Send + 'static + use<F, T>
    where
        F: FnOnce() -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        self.execute_blocking_with(operation, true)
    }

    /// Runs a closure on the Worker pool. Set `ordered` to `false` to allow
    /// work from the same source Context to run in parallel within the pool limit.
    /// Ordering, when enabled, and reentry follow [`Self::execute_blocking`].
    /// The source is selected at the call and submission starts on first poll.
    pub fn execute_blocking_with<F, T>(
        &self,
        operation: F,
        ordered: bool,
    ) -> impl Future<Output = Result<T>> + Send + 'static + use<F, T>
    where
        F: FnOnce() -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let ctx = self.execution_context();
        async move { ctx.execute_blocking(operation, ordered).await }
    }

    /// Returns a read-only stop signal. When called from one of this instance's
    /// deployments it observes that deployment, otherwise it observes the instance.
    pub fn stopping(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        let cancel = self.with_work_scope(|scope| scope.cancel.clone());
        cancel.cancelled_owned()
    }

    /// Starts a managed TCP service on this instance. A managed caller of this
    /// instance supplies the owning scope and must have an assigned EventLoop.
    /// External callers start an instance-level service.
    /// Dropping the startup future cancels unclaimed startup.
    ///
    /// ```compile_fail,E0277
    /// use std::{net::SocketAddr, rc::Rc};
    /// use vertx_rs::{TcpConnection, TcpServerOptions, Vertx};
    ///
    /// fn start(vertx: &Vertx, addr: SocketAddr) {
    ///     let local = Rc::new(42);
    ///     let _ = vertx.serve_tcp(addr, TcpServerOptions::default(), async move |_: TcpConnection<'_>| {
    ///         assert_eq!(*local, 42);
    ///         Ok(())
    ///     });
    /// }
    /// ```
    pub fn serve_tcp<F>(
        &self,
        addr: SocketAddr,
        options: TcpServerOptions,
        handler: F,
    ) -> impl Future<Output = Result<TcpServer>> + Send + 'static + use<F>
    where
        F: for<'a> AsyncFn(TcpConnection<'a>) -> Result<()> + Send + 'static,
    {
        serve_tcp(self.execution_context(), addr, options, handler)
    }

    /// Starts a TCP service with a handler that may hold non-Send state.
    /// Call and poll the startup future in the same owning EventLoop execution.
    /// A different execution returns [`VertxError::ContextMismatch`].
    pub fn serve_tcp_local<F>(
        &self,
        addr: SocketAddr,
        options: TcpServerOptions,
        handler: F,
    ) -> impl Future<Output = Result<TcpServer>> + 'static + use<F>
    where
        F: for<'a> AsyncFn(TcpConnection<'a>) -> Result<()> + 'static,
    {
        let ctx = self.event_loop_context();
        async move { ctx?.serve_tcp(addr, options, handler).await }
    }

    /// Registers a shared TCP listener on the current EventLoop. Poll the
    /// startup and accept connections in the same owning execution.
    /// Request port zero to bind an ephemeral address.
    pub fn listen_tcp(
        &self,
        addr: SocketAddr,
    ) -> impl Future<Output = Result<TcpIncoming>> + 'static + use<> {
        let ctx = self.event_loop_context();
        async move { ctx?.listen_tcp(addr).await }
    }
}

fn timer_cancellation(scope: &WorkScope) -> Result<CancellationToken> {
    scope.ensure_open()?;
    Ok(scope.cancel.clone())
}

async fn serve_tcp<F>(
    ctx: Context,
    addr: SocketAddr,
    options: TcpServerOptions,
    handler: F,
) -> Result<TcpServer>
where
    F: for<'a> AsyncFn(TcpConnection<'a>) -> Result<()> + Send + 'static,
{
    let owner = ctx.clone();
    let task = ctx.spawn_pinned(move || async move {
        Ok(owner
            .serve_tcp(addr, options, handler)
            .await
            .map(startup_ticket))
    })?;
    let cancel = DropGuard::new(task.abort_handle(), |task| task.abort());
    let result = task.await;
    drop(DropGuard::dismiss(cancel));
    Ok(DropGuard::dismiss(result??))
}

fn startup_ticket(server: TcpServer) -> DropGuard<TcpServer, impl FnOnce(TcpServer)> {
    DropGuard::new(server, |server| server.request_stop())
}

#[cfg(test)]
mod tests {
    use super::{TcpConnection, TcpServerOptions, Vertx, startup_ticket};
    use std::time::Duration;

    #[tokio::test]
    async fn dropping_an_unclaimed_startup_result_releases_the_bound_listener() {
        let vertx = Vertx::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .build()
            .unwrap();
        let (ticket, server) = vertx
            .run_on_context(|vertx| async move {
                let server = vertx
                    .serve_tcp_local(
                        "127.0.0.1:0".parse().unwrap(),
                        TcpServerOptions::default(),
                        async |_: TcpConnection<'_>| Ok(()),
                    )
                    .await?;
                Ok((startup_ticket(server.clone()), server))
            })
            .unwrap()
            .await
            .unwrap();

        let addr = server.local_addr();
        assert!(std::net::TcpListener::bind(addr).is_err());
        drop(ticket);
        tokio::time::timeout(Duration::from_secs(3), server.wait_closed())
            .await
            .unwrap()
            .unwrap();
        drop(std::net::TcpListener::bind(addr).unwrap());
        vertx.close().await.unwrap();
    }
}
