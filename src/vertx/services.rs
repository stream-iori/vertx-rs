use super::{Vertx, VertxInner};
use crate::context::Context;
use crate::scope::WorkScope;
use crate::{
    EventBus, Periodic, Result, TaskHandle, TcpConnection, TcpServer, TcpServerOptions, Timer,
};
use std::future::Future;
use std::mem::DropGuard;
use std::net::SocketAddr;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

impl Vertx {
    fn execution_context(&self) -> Context {
        let current = Context::with_current(|current| {
            current.filter(|ctx| ctx.belongs_to(&self.inner)).cloned()
        });
        current.unwrap_or_else(|| {
            let id = self.inner.executors.event_loops.pick();
            Context::new_event_loop(id, &self.inner, None)
        })
    }

    fn with_work_scope<T>(&self, inspect: impl FnOnce(&WorkScope) -> T) -> T {
        Context::with_current(|current| {
            let scope = current
                .filter(|ctx| ctx.belongs_to(&self.inner))
                .map_or(&self.inner.lifetime.scope, Context::scope);
            inspect(scope)
        })
    }

    /// Returns this instance's EventBus. Consumer ownership is set at registration.
    pub fn event_bus(&self) -> Result<EventBus> {
        self.inner.event_bus()
    }

    /// Queues a Send future on this instance. In a managed execution of this
    /// instance the task inherits its scope and executor. Other callers submit
    /// instance-level work to an EventLoop.
    ///
    /// ```compile_fail,E0277
    /// use std::rc::Rc;
    /// use vertx_rs::Vertx;
    ///
    /// fn dispatch(vertx: &Vertx) {
    ///     let local = Rc::new(42);
    ///     let _ = vertx.spawn(async move { Ok(*local) });
    /// }
    /// ```
    pub fn spawn<F, T>(&self, future: F) -> Result<TaskHandle<T>>
    where
        F: Future<Output = Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        self.execution_context().spawn(future)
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
    /// See [`crate::managed::execute_blocking`] for cancellation and reentry.
    pub fn execute_blocking<F, T>(
        &self,
        operation: F,
    ) -> impl Future<Output = Result<T>> + Send + 'static + use<F, T>
    where
        F: FnOnce() -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let ctx = self.execution_context();
        async move { ctx.execute_blocking(operation).await }
    }

    /// Runs a closure on the Worker pool without the source's FIFO slot.
    pub fn execute_blocking_unordered<F, T>(
        &self,
        operation: F,
    ) -> impl Future<Output = Result<T>> + Send + 'static + use<F, T>
    where
        F: FnOnce() -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let ctx = self.execution_context();
        async move { ctx.execute_blocking_unordered(operation).await }
    }

    /// Returns a read-only stop signal. When called from one of this instance's
    /// deployments it observes that deployment, otherwise it observes the instance.
    pub fn stopping(&self) -> Result<impl Future<Output = ()> + Send + 'static + use<>> {
        let cancel = self.with_work_scope(|scope| scope.cancel.clone());
        Ok(cancel.cancelled_owned())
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
}

impl VertxInner {
    pub(super) fn event_bus(&self) -> Result<EventBus> {
        self.ensure_open()?;
        Ok(self.services.event_bus.clone())
    }
}

pub(super) fn timer_cancellation(scope: &WorkScope) -> Result<CancellationToken> {
    scope.ensure_open()?;
    Ok(scope.cancel.clone())
}

pub(super) async fn serve_tcp<F>(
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
    use crate::managed;
    use std::time::Duration;

    #[tokio::test]
    async fn dropping_an_unclaimed_startup_result_releases_the_bound_listener() {
        let vertx = Vertx::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .build()
            .unwrap();
        let (ticket, server) = vertx
            .spawn(async {
                let server = managed::serve_tcp_local(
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
