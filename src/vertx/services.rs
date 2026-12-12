use super::Vertx;
use crate::context::Context;
use crate::task::{JoinHandle, TaskScope};
use crate::{EventBus, Result, TcpConnection, TcpIncoming, TcpServer, TcpServerOptions};
use std::future::Future;
use std::mem::DropGuard;
use std::net::SocketAddr;

impl Vertx {
    pub(crate) fn new_context(&self) -> Context {
        Context::new_event_loop(self.inner.executors.event_loops.pick(), &self.inner, None)
    }
    /// A shareable sender for this runtime.
    pub fn event_bus(&self) -> EventBus {
        self.inner.services.event_bus.clone()
    }

    /// Creates a stable instance-level destination on a single EventLoop.
    pub fn task_scope(&self) -> Result<TaskScope> {
        self.inner.lifetime.scope.ensure_open()?;
        Ok(TaskScope::new(self.new_context()))
    }
    /// Immediately submits independent instance work. Use a context for deployment work.
    ///
    /// ```compile_fail,E0277
    /// fn invalid(vx: &vertx_rs::Vertx) {
    ///     let value = std::rc::Rc::new(42);
    ///     vx.spawn(async move { *value }).unwrap();
    /// }
    /// ```
    pub fn spawn<F>(&self, future: F) -> Result<JoinHandle<F::Output>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.new_context().submit(future)
    }
    /// Waits for instance shutdown.
    pub fn stopping(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        self.inner.lifetime.scope.cancel.clone().cancelled_owned()
    }
    /// Runs a cancellation-safe operation until instance shutdown.
    pub fn until_stopping<F: Future>(
        &self,
        future: F,
    ) -> impl Future<Output = Option<F::Output>> + use<F> {
        crate::context::until_stop(self.stopping(), future)
    }

    /// Starts an instance-level TCP service with the default connection budget.
    pub fn serve_tcp<F>(
        &self,
        addr: SocketAddr,
        handler: F,
    ) -> impl Future<Output = Result<TcpServer>> + Send + 'static + use<F>
    where
        F: for<'a> AsyncFn(TcpConnection<'a>) -> Result<()> + Send + 'static,
    {
        self.serve_tcp_with(addr, TcpServerOptions::default(), handler)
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
    ///     let _ = vertx.serve_tcp_with(addr, TcpServerOptions::default(), async move |_: TcpConnection<'_>| {
    ///         assert_eq!(*local, 42);
    ///         Ok(())
    ///     });
    /// }
    /// ```
    pub fn serve_tcp_with<F>(
        &self,
        addr: SocketAddr,
        options: TcpServerOptions,
        handler: F,
    ) -> impl Future<Output = Result<TcpServer>> + Send + 'static + use<F>
    where
        F: for<'a> AsyncFn(TcpConnection<'a>) -> Result<()> + Send + 'static,
    {
        let ctx = self.new_context();
        serve_tcp(ctx, addr, options, handler)
    }
}
impl crate::LocalContext {
    /// Starts a local TCP service with the default connection budget.
    pub fn serve_tcp<F>(
        &self,
        addr: SocketAddr,
        handler: F,
    ) -> impl Future<Output = Result<TcpServer>> + 'static + use<F>
    where
        F: for<'a> AsyncFn(TcpConnection<'a>) -> Result<()> + 'static,
    {
        self.serve_tcp_with(addr, TcpServerOptions::default(), handler)
    }
    /// Starts a TCP service on this EventLoop with explicit options.
    pub fn serve_tcp_with<F>(
        &self,
        addr: SocketAddr,
        options: TcpServerOptions,
        handler: F,
    ) -> impl Future<Output = Result<TcpServer>> + 'static + use<F>
    where
        F: for<'a> AsyncFn(TcpConnection<'a>) -> Result<()> + 'static,
    {
        let ctx = self.ctx.clone();
        async move { ctx.serve_tcp(addr, options, handler).await }
    }
    /// Registers a shared TCP listener on the current EventLoop. Poll the
    /// startup and accept connections in the same owning execution.
    /// Request port zero to bind an ephemeral address.
    pub fn listen_tcp(
        &self,
        addr: SocketAddr,
    ) -> impl Future<Output = Result<TcpIncoming>> + 'static + use<> {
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
    use super::{TcpConnection, TcpServerOptions, startup_ticket};
    use std::time::Duration;

    #[tokio::test]
    async fn dropping_an_unclaimed_startup_result_releases_the_bound_listener() {
        let runtime = crate::VertxRuntime::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .build()
            .unwrap();
        let vertx = runtime.vertx();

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
        tokio::time::timeout(Duration::from_secs(3), server.closed())
            .await
            .unwrap()
            .unwrap();
        drop(std::net::TcpListener::bind(addr).unwrap());
        runtime.close().await.unwrap();
    }
}
