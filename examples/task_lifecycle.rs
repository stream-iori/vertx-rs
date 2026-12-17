//! 丢弃任务句柄后任务仍会执行。注销一个订阅不会影响同一部署的其他订阅。
//! cargo run --example task_lifecycle

use tokio::sync::oneshot;
use vertx_rs::{Result, Vertx, VertxError, eventbus::RequestAddress};

const COUNT: RequestAddress<(), u32> = RequestAddress::new("count");
const HEALTH: RequestAddress<(), &'static str> = RequestAddress::new("counter.health");

async fn run(vertx: &Vertx) -> Result<()> {
    let (send, receive) = oneshot::channel();
    let deployment = vertx
        .deployer()
        .start(async move |ctx| {
            let event_bus = ctx.vertx().event_bus();
            event_bus.respond(&HEALTH, |_| async { "ready" })?;

            let mut count = 0;
            let subscription = event_bus.on_request(&COUNT, move |request| {
                count += 1;
                request.reply(count)
            })?;

            // 子任务稍后才有机会运行，它会把计数订阅交给应用。
            let task = ctx.spawn(async move {
                let _ = send.send(subscription);
            })?;
            drop(task);
            Ok(())
        })
        .await?;

    let subscription = receive.await.expect("子任务已交回订阅");
    println!("丢弃句柄后，子任务仍然完成了");

    let event_bus = vertx.event_bus();
    assert_eq!(event_bus.request(&COUNT, ()).await?, 1);
    assert_eq!(event_bus.request(&COUNT, ()).await?, 2);

    subscription.unsubscribe().await?;
    assert!(matches!(
        event_bus.request(&COUNT, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    assert_eq!(event_bus.request(&HEALTH, ()).await?, "ready");
    println!("计数订阅已注销，健康检查仍返回 ready");
    deployment.stop().await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
