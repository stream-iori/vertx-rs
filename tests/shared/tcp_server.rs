use super::super::support::local;
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::ops::AsyncFn;
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{
    Result, Vertx, VertxError, VertxRuntime, deployment::Deployment, net::TcpConnection,
    net::TcpServer, net::TcpServerOptions, runtime::ShutdownOptions,
};

pub(super) const GRACE: Duration = Duration::from_secs(2);
pub(super) const DEADLINE: Duration = Duration::from_secs(5);

pub(super) fn ephemeral() -> SocketAddr {
    (Ipv4Addr::LOCALHOST, 0).into()
}

pub(super) fn options(max: usize) -> TcpServerOptions {
    TcpServerOptions::default().with_max_connections_per_address(NonZeroUsize::new(max).unwrap())
}

pub(super) fn instance() -> VertxRuntime {
    VertxRuntime::builder()
        .event_loop_threads(2)
        .worker_threads(1)
        .shutdown_options(
            ShutdownOptions::default().with_task_drain_timeout(Duration::from_secs(1)),
        )
        .build()
        .unwrap()
}

pub(super) async fn start<F, H>(
    vertx: &Vertx,
    addr: SocketAddr,
    opts: TcpServerOptions,
    factory: F,
) -> Result<(Deployment, TcpServer)>
where
    F: FnOnce() -> H + Send + 'static,
    H: for<'a> AsyncFn(TcpConnection<'a>) -> Result<()> + 'static,
{
    let (tx, rx) = oneshot::channel();
    let deployment = vertx
        .deploy(local(move |ctx| async move {
            let server = ctx.serve_tcp_with_options(addr, opts, factory()).await?;
            tx.send(server).map_err(|_| VertxError::ReplyClosed)
        }))
        .await?;
    let server = rx.await.map_err(|_| VertxError::ReplyClosed)?;
    Ok((deployment, server))
}
