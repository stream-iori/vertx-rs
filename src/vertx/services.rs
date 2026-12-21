use super::Vertx;
use crate::blocking_pool::PoolId;
use crate::context::Context;
use crate::diagnostics::CloseStage;
use crate::task::TaskHandle;
use crate::{
    ContextHandle, EventBus, Result, TcpConnection, TcpListener, TcpServer, TcpServerOptions,
};
use std::future::Future;
use std::mem::DropGuard;
use std::net::SocketAddr;

impl Vertx {
    fn create_event_loop_context(&self) -> Context {
        Context::new_event_loop(
            self.inner.executors.event_loops.pick(),
            &self.inner,
            None,
            None,
        )
    }

    /// Returns the shared bus for this instance. Send from any thread.
    /// Register consumers from a managed Context of this instance.
    pub fn event_bus(&self) -> EventBus {
        self.inner.services.event_bus.clone()
    }

    /// Creates an independent Context on one EventLoop and returns its handle.
    /// All submissions through the handle share a Context ID. Even when called from
    /// a deployment, the new Context belongs to the instance and stops with it.
    /// Returns [`crate::VertxError::VertxClosed`] if the instance rejects new work.
    pub fn new_context(&self) -> Result<ContextHandle> {
        self.inner.lifetime.scope.ensure_open()?;
        Ok(ContextHandle::new(self.create_event_loop_context()))
    }

    /// Immediately submits independent instance work. Use a context for deployment work.
    ///
    /// ```compile_fail,E0277
    /// fn invalid(vertx: &vertx_rs::Vertx) {
    ///     let value = std::rc::Rc::new(42);
    ///     vertx.spawn(async move { *value }).unwrap();
    /// }
    /// ```
    pub fn spawn<F>(&self, future: F) -> Result<TaskHandle<F::Output>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.create_event_loop_context().submit(future)
    }

    /// Submits independent work to the default blocking pool. Each call creates
    /// a separate Context. A full pool returns [`crate::VertxError::Overloaded`].
    /// Running closures cannot be interrupted.
    pub fn spawn_blocking<F, T>(&self, f: F) -> Result<TaskHandle<T>>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.create_event_loop_context()
            .submit_blocking(f, PoolId::DEFAULT)
    }

    /// Returns whether ordinary work admission has closed. During TCP drain it remains open.
    /// Cleanup and thread joins may still be in progress. Await [`crate::Vertx::wait_closed`]
    /// to confirm that all executor threads have exited.
    pub fn is_work_admission_closed(&self) -> bool {
        self.inner.lifetime.scope.instance_admission_closed()
    }

    /// Resolves when the instance signals tasks to stop, before cleanup completes.
    pub fn wait_for_stop_signal(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        self.inner.lifetime.scope.cancel.clone().cancelled_owned()
    }

    /// Runs a cancellation-safe operation until instance shutdown.
    pub fn run_until_stopping<F: Future>(
        &self,
        future: F,
    ) -> impl Future<Output = Option<F::Output>> + use<F> {
        crate::context::until_stop(self.wait_for_stop_signal(), future)
    }

    /// Samples counters and current operations without dispatching work.
    /// The result is not a globally atomic snapshot.
    pub fn diagnostics_snapshot(&self) -> crate::DiagnosticsSnapshot {
        let mut snapshot = self.inner.services.diagnostics.snapshot();
        if !snapshot.enabled {
            return snapshot;
        }
        snapshot.event_loop_affinities = self.inner.executors.event_loops.affinities.clone();
        if let Some(result) = self.inner.close_result.borrow().as_ref() {
            snapshot.close_stage = if result.is_ok() {
                CloseStage::Closed
            } else {
                CloseStage::Failed
            };
        }
        snapshot
    }

    /// Returns the configured number of EventLoops, each with one OS thread.
    pub fn event_loop_thread_count(&self) -> usize {
        self.inner.executors.event_loops.size()
    }

    /// Returns the number of OS threads dedicated to Worker futures.
    pub fn worker_thread_count(&self) -> usize {
        self.inner.executors.workers.threads()
    }

    /// Starts an instance-level TCP service with the default connection budget.
    pub fn serve_tcp<F>(
        &self,
        addr: SocketAddr,
        handler: F,
    ) -> impl Future<Output = Result<TcpServer>> + Send + 'static + use<F>
    where
        F: AsyncFn(TcpConnection<'_>) -> Result<()> + Send + 'static,
    {
        self.serve_tcp_with_options(addr, TcpServerOptions::default(), handler)
    }

    /// Starts an instance-level service with explicit settings.
    /// Dropping the startup future cancels unclaimed startup.
    ///
    /// ```compile_fail,E0277
    /// use std::{net::SocketAddr, rc::Rc};
    /// use vertx_rs::{net::TcpConnection, net::TcpServerOptions, Vertx};
    ///
    /// fn start(vertx: &Vertx, addr: SocketAddr) {
    ///     let local = Rc::new(42);
    ///     let _ = vertx.serve_tcp_with_options(addr, TcpServerOptions::default(), async move |_: TcpConnection<'_>| {
    ///         assert_eq!(*local, 42);
    ///         Ok(())
    ///     });
    /// }
    /// ```
    pub fn serve_tcp_with_options<F>(
        &self,
        addr: SocketAddr,
        options: TcpServerOptions,
        handler: F,
    ) -> impl Future<Output = Result<TcpServer>> + Send + 'static + use<F>
    where
        F: AsyncFn(TcpConnection<'_>) -> Result<()> + Send + 'static,
    {
        let ctx = self.create_event_loop_context();
        serve_tcp(ctx, addr, options, handler)
    }
}

impl crate::EventLoopContext {
    /// Starts a local TCP service with the default connection budget.
    /// Port zero follows the deployment group rules of [`Self::listen_tcp`].
    pub fn serve_tcp<F>(
        &self,
        addr: SocketAddr,
        handler: F,
    ) -> impl Future<Output = Result<TcpServer>> + 'static + use<F>
    where
        F: AsyncFn(TcpConnection<'_>) -> Result<()> + 'static,
    {
        self.serve_tcp_with_options(addr, TcpServerOptions::default(), handler)
    }

    /// Starts a TCP service on this EventLoop with explicit options.
    /// Port zero follows [`Self::listen_tcp`]. Shared services require equal limits.
    pub fn serve_tcp_with_options<F>(
        &self,
        addr: SocketAddr,
        options: TcpServerOptions,
        handler: F,
    ) -> impl Future<Output = Result<TcpServer>> + 'static + use<F>
    where
        F: AsyncFn(TcpConnection<'_>) -> Result<()> + 'static,
    {
        let ctx = self.ctx.clone();
        async move { ctx.serve_tcp(addr, options, handler).await }
    }

    /// Registers a shared TCP listener on the current EventLoop. Poll the
    /// startup and accept connections in the same owning execution.
    /// Port zero shares an ephemeral address across members of one
    /// [`crate::deployment::DeploymentBuilder::deploy_many`] call. Repeated
    /// requests by one member get distinct sockets. Outside a group, each
    /// request gets a fresh port.
    pub fn listen_tcp(
        &self,
        addr: SocketAddr,
    ) -> impl Future<Output = Result<TcpListener>> + 'static + use<> {
        let ctx = self.ctx.clone();
        async move { ctx.listen_tcp(addr).await }
    }
}

async fn serve_tcp<F>(
    ctx: Context,
    addr: SocketAddr,
    options: TcpServerOptions,
    handler: F,
) -> Result<TcpServer>
where
    F: AsyncFn(TcpConnection<'_>) -> Result<()> + Send + 'static,
{
    let owner = ctx.clone();
    let task = ctx.spawn_pinned(move || async move {
        Ok(owner
            .serve_tcp(addr, options, handler)
            .await
            .map(startup_ticket))
    })?;
    let cancel = DropGuard::new(task.abort_handle().clone(), |task| task.abort());
    let result = task.await;
    drop(DropGuard::dismiss(cancel));
    Ok(DropGuard::dismiss(result??))
}

fn startup_ticket(server: TcpServer) -> DropGuard<TcpServer, impl FnOnce(TcpServer)> {
    DropGuard::new(server, |server| server.signal_stop())
}

#[cfg(test)]
mod tests {
    use super::{TcpConnection, TcpServerOptions, startup_ticket};
    use std::time::Duration;

    #[tokio::test]
    async fn dropping_an_unclaimed_startup_result_releases_the_bound_listener() {
        let vertx = crate::Vertx::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .build()
            .unwrap();

        let (ticket, server) = vertx
            .spawn(async move {
                let server = crate::context::Context::current()
                    .unwrap()
                    .serve_tcp(
                        "127.0.0.1:0".parse().unwrap(),
                        TcpServerOptions::default(),
                        async |_: TcpConnection<'_>| Ok(()),
                    )
                    .await?;
                Ok::<_, crate::VertxError>((startup_ticket(server.clone()), server))
            })
            .unwrap()
            .await
            .unwrap()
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
