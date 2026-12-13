//! 用 Tokio interval 产生节拍，停止部署时结束周期任务。
//! cargo run --example periodic_task

use std::time::Duration;
use tokio::{sync::mpsc, time};
use vertx_rs::{Result, VertxRuntime};

async fn heartbeat(send: mpsc::Sender<u32>) {
    // 第一次 tick 立即就绪。落后时跳过错过的节拍。
    let mut ticks = time::interval(Duration::from_millis(10));
    ticks.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    for n in 1.. {
        ticks.tick().await;
        if send.send(n).await.is_err() {
            break;
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::try_new()?;
    runtime
        .run(async |vertx| {
            let (send, mut receive) = mpsc::channel(1);
            let deployment = vertx
                .deployer()
                .start(async move |ctx| {
                    // 停止时可以取消等待中的 tick 或发送，允许丢弃最后一个节拍。
                    ctx.spawn(ctx.run_until_stopping(heartbeat(send)))?;
                    Ok(())
                })
                .await?;

            for n in 1..=3 {
                assert_eq!(receive.recv().await, Some(n));
                println!("tick {n}");
            }
            deployment.stop().await?;
            assert!(receive.is_closed());
            println!("部署已停止，周期任务已退出");
            Ok(())
        })
        .await
}
