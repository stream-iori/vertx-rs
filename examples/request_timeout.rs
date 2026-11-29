//! 请求超时后，已经入队的消息仍可读取，迟到回复得到 ReplyClosed。
//! cargo run --example request_timeout
mod support;

use std::time::Duration;
use vertx_rs::{RequestAddress, RequestOptions, Result, Vertx, VertxError};

const LOOKUP: RequestAddress<u32, u32> = RequestAddress::new("lookup");

async fn run(vertx: &Vertx) -> Result<()> {
    let bus = vertx.event_bus()?;
    let mut inbox = bus.request_consumer(&LOOKUP)?;
    let timeout = Duration::from_millis(30);

    // 先等调用方超时，再从队列取请求，不靠服务端 sleep 控制先后。
    let result = bus
        .request_with(&LOOKUP, 21, RequestOptions::new().with_timeout(timeout))
        .await;
    assert!(matches!(result, Err(VertxError::Timeout(limit)) if limit == timeout));

    let request = inbox.recv().await?.expect("request remains queued");
    assert_eq!(*request.body(), 21);
    assert!(matches!(request.reply(42), Err(VertxError::ReplyClosed)));
    println!("request timed out; queued request survived; late reply was closed");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    let outcome = support::bounded(run(&vertx)).await;
    support::finish(&vertx, outcome).await
}
