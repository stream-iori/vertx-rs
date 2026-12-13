//! 两个 EventLoop 共用一个 HTTP/1.1 端口，Axum 路由返回处理请求的 EventLoop ID。
//! cargo run -p vertx-rs-axum --example axum_http1

mod support;

use axum::{Router, extract::ConnectInfo, routing::get};
use std::{collections::HashSet, net::SocketAddr, time::Duration};
use vertx_rs::{
    Result, VertxError, VertxHandle, VertxRuntime, diagnostics::ExecutionInfo, net::TcpServer,
    net::TcpServerOptions,
};

const DRAIN_GRACE: Duration = Duration::from_secs(1);

async fn report_event_loop(ConnectInfo(peer): ConnectInfo<SocketAddr>) -> String {
    assert!(peer.ip().is_loopback());
    let event_loop = ExecutionInfo::current()
        .and_then(|execution| execution.event_loop_id)
        .expect("HTTP handler runs on an EventLoop");

    tokio::task::yield_now().await;
    assert_eq!(
        ExecutionInfo::current().and_then(|execution| execution.event_loop_id),
        Some(event_loop),
    );
    format!("{event_loop:?}")
}

async fn check_shared_port(addr: SocketAddr, expected_owner: &str) -> Result<()> {
    let mut owners = HashSet::new();
    for _ in 0..16 {
        let owner = support::request(addr)
            .await
            .map_err(|error| VertxError::Other(format!("HTTP request to {addr}: {error}")))?;
        if !owners.contains(&owner) {
            println!("{addr} -> {owner}");
            owners.insert(owner);
        }
        if owners.len() == 2 {
            break;
        }
    }
    assert_eq!(owners.len(), 2);
    assert!(owners.contains(expected_owner));
    Ok(())
}

async fn run(vx: &VertxHandle) -> Result<[TcpServer; 2]> {
    let router = Router::new().route("/", get(report_event_loop));
    let options = TcpServerOptions::default();
    let addr = support::loopback();

    let first = vertx_rs_axum::serve_axum_with_options(vx, addr, router.clone(), options).await?;

    let addr = first.local_addr();

    let (second, execution) = support::deploy(vx, addr, router, None).await?;
    let second_loop = execution
        .event_loop_id
        .expect("Verticle runs on an EventLoop");

    let expected_owner = format!("{second_loop:?}");

    check_shared_port(addr, &expected_owner).await?;
    Ok([first, second])
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(2)
        .worker_threads(1)
        .build()?;

    let outcome = run(runtime.vertx_handle()).await;
    match outcome {
        Ok(services) => runtime.close_with_drain(&services, DRAIN_GRACE).await,
        Err(cause) => {
            let close_result = runtime.close().await;
            match close_result {
                Ok(()) => Err(cause),
                Err(cleanup) => Err(VertxError::LifecycleFailed {
                    cause: Box::new(cause),
                    cleanup: vec![cleanup],
                }),
            }
        }
    }
}
