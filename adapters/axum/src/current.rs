//! Axum services owned by the current managed Vertx execution.

use super::connection_handler;
use axum::Router;
use std::future::Future;
use std::net::SocketAddr;
use vertx_rs::{Result, TcpServer, TcpServerOptions, current};

/// Starts an HTTP/1.1 server in the current scope with default TCP options.
pub fn serve_axum(
    addr: SocketAddr,
    router: Router,
) -> impl Future<Output = Result<TcpServer>> + Send + 'static {
    serve_axum_with_options(addr, router, TcpServerOptions::default())
}

/// Starts an HTTP/1.1 server in the current scope with explicit TCP options.
/// Use from a managed execution that has an assigned EventLoop.
pub fn serve_axum_with_options(
    addr: SocketAddr,
    router: Router,
    options: TcpServerOptions,
) -> impl Future<Output = Result<TcpServer>> + Send + 'static {
    current::serve_tcp(addr, options, connection_handler(router))
}
