//! 请求超时后，已经入队的消息还在，但调用方不再等回复。
//! cargo run --example request_timeout

use std::time::Duration;
use vertx_rs::{Result, Vertx, VertxError, eventbus::RequestAddress};

const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");

async fn run(vertx: &Vertx) -> Result<()> {
    let event_bus = vertx.event_bus();
    let task = vertx.spawn(async move {
        // 1. 注册一个手动读取的邮箱，先不取消息。
        let mut inbox = event_bus.subscribe_requests(&DOUBLE)?;

        // 2. 发出请求。没人回复，30 毫秒后调用方超时。
        let client = event_bus
            .requester(&DOUBLE)
            .with_timeout(Duration::from_millis(30));
        let result = client.request(21).await;
        assert!(matches!(result, Err(VertxError::RequestTimeout(_))));
        println!("调用方等待 30 毫秒后超时");

        // 3. 现在才取出请求。消息还在，但回复已经发不回去了。
        let request = inbox.recv().await?.expect("请求已入队");
        let answer = request.body() * 2;
        println!("收到请求 {}，尝试回复 {answer}", request.body());
        assert!(matches!(
            request.reply(answer),
            Err(VertxError::ReplyClosed)
        ));
        println!("调用方已停止等待，回复失败 ReplyClosed");
        Ok(())
    })?;
    task.await?
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
