//! cargo run --example message_stream

use futures::{StreamExt, TryStreamExt};
use tokio::sync::oneshot;
use vertx_rs::{Result, VertxRuntime, eventbus::MessageAddress};

const VALUES: MessageAddress<u32> = MessageAddress::new("values");

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::try_new()?;
    runtime
        .run(async |vertx| {
            let (report, total) = oneshot::channel();
            vertx
                .deployer()
                .start(async move |ctx| {
                    let inbox = ctx.vertx().event_bus().subscribe(&VALUES)?;
                    // 在订阅所属的 Context 读取，取满三条后释放订阅。
                    ctx.spawn(async move {
                        let sum = inbox
                            .into_stream()
                            .take(3)
                            .try_fold(
                                0,
                                |sum, message| async move { Ok(sum + message.into_body()) },
                            )
                            .await;
                        let _ = report.send(sum);
                    })?;
                    Ok(())
                })
                .await?;
            let bus = vertx.event_bus();
            for value in 1..=3 {
                bus.send(&VALUES, value).await?;
            }
            let sum = total.await.expect("读取任务已返回")?;
            assert_eq!(sum, 6);
            println!("sum = {sum}");
            Ok(())
        })
        .await
}
