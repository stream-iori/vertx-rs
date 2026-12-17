//! 把邮箱转成 Stream，读取三条消息并求和。
//! cargo run --example message_stream

use futures::{StreamExt, TryStreamExt};
use vertx_rs::{Result, Vertx, eventbus::MessageAddress};

const VALUES: MessageAddress<u32> = MessageAddress::new("values");

async fn run(vertx: &Vertx) -> Result<()> {
    let event_bus = vertx.event_bus();
    let task = vertx.spawn(async move {
        let inbox = event_bus.receiver(&VALUES)?;
        for value in 1..=3 {
            event_bus.send(&VALUES, value).await?;
        }

        inbox
            .into_stream()
            .take(3)
            .try_fold(
                0,
                |sum, message| async move { Ok(sum + message.into_body()) },
            )
            .await
    })?;

    let sum = task.await??;
    assert_eq!(sum, 6);
    println!("sum = {sum}");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
