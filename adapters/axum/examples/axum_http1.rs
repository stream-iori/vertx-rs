//! 启动一个 Axum 路由，发送一次 HTTP 请求，然后排空并关闭服务。
//! cargo run -p vertx-rs-axum --example axum_http1

mod support;

use axum::Router;
use axum::routing::get;
use std::time::Duration;
use vertx_rs::{Result, Vertx};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let router = Router::new().route("/", get(|| async { "hello" }));
    let server = match vertx_rs_axum::serve_axum(&vertx, support::loopback(), router).await {
        Ok(server) => server,
        Err(error) => {
            if let Err(cleanup) = vertx.close().await {
                eprintln!("关闭实例失败 {cleanup}");
            }
            return Err(error);
        }
    };

    // 先保存请求结果，即使客户端失败也要等待关闭。
    let response = support::request(server.local_addr()).await;
    let closed = vertx
        .close_with_drain(&[server], Duration::from_secs(1))
        .await;
    let body = response?;
    closed?;
    assert_eq!(body, "hello");
    println!("GET / -> {body}");
    Ok(())
}
