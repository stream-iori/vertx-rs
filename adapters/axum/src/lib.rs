#![doc = include_str!("../README.md")]

use axum::Router;
use axum::extract::ConnectInfo;
use hyper::server::conn::http1;
use hyper::service::{Service, service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::service::TowerToHyperService;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;
use vertx_rs::net::{TcpConnection, TcpServer, TcpServerOptions};
use vertx_rs::{Result, Vertx, VertxError};

/// Serve a router on the owning EventLoop with the default TCP options.
///
/// ```
/// use axum::{Router, routing::get};
/// use std::net::SocketAddr;
/// use vertx_rs::{Result, net::TcpServer, Vertx};
///
/// async fn start(vertx: &Vertx, addr: SocketAddr) -> Result<TcpServer> {
///     let router = Router::new().route("/", get(|| async { "hello" }));
///     vertx_rs_axum::serve_axum(vertx, addr, router).await
/// }
/// ```
pub fn serve_axum(
    vertx: &Vertx,
    addr: SocketAddr,
    router: Router,
) -> impl Future<Output = Result<TcpServer>> + Send + 'static + use<> {
    serve_axum_with_options(vertx, addr, router, TcpServerOptions::default())
}

/// Serve HTTP/1.1 with explicit TCP service options.
///
/// Pass the server to [`vertx_rs::Vertx::close_with_drain`] or await
/// [`TcpServer::close`] before closing the instance. In-flight requests can
/// continue using application services while draining.
pub fn serve_axum_with_options(
    vertx: &Vertx,
    addr: SocketAddr,
    router: Router,
    options: TcpServerOptions,
) -> impl Future<Output = Result<TcpServer>> + Send + 'static + use<> {
    vertx.serve_tcp_with_options(addr, options, connection_handler(router))
}

/// Serves a router on the current EventLoop using the default connection budget.
/// The owning deployment stops the server when it shuts down.
pub async fn serve_axum_local(
    ctx: &vertx_rs::EventLoopContext,
    addr: SocketAddr,
    router: Router,
) -> Result<TcpServer> {
    serve_axum_local_with_options(ctx, addr, router, TcpServerOptions::default()).await
}

/// Serves the router inside the current local deployment with explicit TCP options.
pub async fn serve_axum_local_with_options(
    ctx: &vertx_rs::EventLoopContext,
    addr: SocketAddr,
    router: Router,
    options: TcpServerOptions,
) -> Result<TcpServer> {
    ctx.serve_tcp_with_options(addr, options, connection_handler(router))
        .await
}

fn connection_handler(
    router: Router,
) -> impl AsyncFn(TcpConnection<'_>) -> Result<()> + Send + 'static {
    async move |connection: TcpConnection<'_>| {
        let peer = ConnectInfo(connection.peer_addr());
        let router = TowerToHyperService::new(router.clone());
        let service = service_fn(move |mut request| {
            request.extensions_mut().insert(peer);
            router.call(request)
        });
        let stopping = connection.wait_for_stop_signal();
        let mut http = http1::Builder::new();
        http.timer(TokioTimer::new())
            .header_read_timeout(Duration::from_secs(30));
        let mut http = pin!(http.serve_connection(TokioIo::new(connection), service));
        let result = tokio::select! {
            biased;
            _ = stopping => {
                http.as_mut().graceful_shutdown();
                http.await
            }
            result = http.as_mut() => result,
        };
        result.map_err(|error| VertxError::other(format!("HTTP/1.1 connection: {error}")))
    }
}
