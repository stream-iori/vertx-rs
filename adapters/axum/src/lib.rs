//! Axum routing on vertx-rs managed HTTP/1.1 connections.

use axum::{Router, extract::ConnectInfo};
use hyper::server::conn::http1;
use hyper::service::{Service, service_fn};
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use std::{future::Future, net::SocketAddr, pin::pin, time::Duration};
use vertx_rs::{Result, TcpConnection, TcpServer, TcpServerOptions, Vertx, VertxError};

/// Serve a router on the owning EventLoop with the default TCP options.
///
/// ```
/// use axum::{Router, routing::get};
/// use std::net::SocketAddr;
/// use vertx_rs::{Result, TcpServer, Vertx};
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
/// Use [`TcpServerOptions::with_exception_handler`] to observe failures from
/// the listener and HTTP/1.1 connection tasks. Startup errors are returned by
/// the future. An HTTP response status belongs to the router's response.
///
/// Await the returned server's shutdown before closing Vertx to keep application
/// services available while in-flight HTTP requests finish. The server reports
/// a drain timeout after its connections have been cleaned up.
pub fn serve_axum_with_options(
    vertx: &Vertx,
    addr: SocketAddr,
    router: Router,
    options: TcpServerOptions,
) -> impl Future<Output = Result<TcpServer>> + Send + 'static + use<> {
    vertx.serve_tcp(addr, options, connection_handler(router))
}

fn connection_handler(
    router: Router,
) -> impl for<'a> AsyncFn(TcpConnection<'a>) -> Result<()> + Send + 'static {
    async move |connection: TcpConnection<'_>| {
        let peer = ConnectInfo(connection.peer_addr());
        let router = TowerToHyperService::new(router.clone());
        let service = service_fn(move |mut request| {
            request.extensions_mut().insert(peer);
            router.call(request)
        });
        let stopping = connection.stopping();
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
        result.map_err(|error| VertxError::Other(format!("HTTP/1.1 connection: {error}")))
    }
}
