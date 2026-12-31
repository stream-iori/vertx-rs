//! 调用方超时后，接收方仍能取到请求，也能知道对方已停止等待。
//! cargo run --example request_timeout

use std::time::Duration;
use vertx_rs::eventbus::{EventBus, RequestAddress};
use vertx_rs::{Result, Vertx, VertxError};

const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");

async fn run_request(event_bus: EventBus) -> Result<()> {
    // 1. 注册邮箱，先不取消息。
    let mut inbox = event_bus.consumer(&DOUBLE)?.receiver()?;

    // 2. 等待超时。调用方放弃回复，已经入队的请求还在。
    let client = event_bus
        .requester(&DOUBLE)
        .with_timeout(Duration::from_millis(30));
    let result = client.request(21).await;
    assert!(matches!(result, Err(VertxError::RequestTimeout(_))));
    println!("调用方等待 30 毫秒后超时");

    // 3. 现在才收件。wait_closed() 立即完成，尝试回复会失败。
    let request = inbox.recv().await?.expect("请求已入队");
    let (value, mut reply) = request.into_body_and_reply();
    reply.wait_closed().await;
    let answer = value * 2;
    assert!(matches!(reply.send(answer), Err(VertxError::ReplyClosed)));
    println!("收到 {value}，回复 {answer} 时得到 ReplyClosed");
    Ok(())
}

async fn run(vertx: &Vertx) -> Result<()> {
    let task = vertx.spawn(run_request(vertx.event_bus()))?;
    task.await?
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
