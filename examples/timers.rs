//! 定时任务发出三次心跳，两个订阅者收到相同的序列。
//! cargo run --example timers
mod support;

use std::time::Duration;
use vertx_rs::{MessageAddress, Result, Vertx, VertxError};

const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");

async fn run(vertx: &Vertx) -> Result<()> {
    let bus = vertx.event_bus();
    // 先订阅再广播。默认队列容量能容纳这三条消息。
    let mut monitor = bus.consumer(&HEARTBEAT)?;
    let mut audit = bus.consumer(&HEARTBEAT)?;

    let publisher = vertx.run_on_context(move |vertx| async move {
        vertx.sleep(Duration::from_millis(10)).await?;
        let mut timer = vertx.periodic(Duration::ZERO, Duration::from_millis(10))?;
        for sequence in 1..=3 {
            timer.tick().await?;
            let report = bus.publish(&HEARTBEAT, sequence)?;
            assert_eq!(report.enqueued, 2);
            assert_eq!(report.dropped, 0);
        }
        timer.cancel();
        assert!(matches!(
            timer.tick().await,
            Err(VertxError::TimerCancelled)
        ));
        Ok(())
    })?;

    publisher.await?;
    for expected in 1..=3 {
        assert_eq!(
            monitor
                .recv()
                .await?
                .expect("monitor heartbeat")
                .into_body(),
            expected
        );
        assert_eq!(
            audit.recv().await?.expect("audit heartbeat").into_body(),
            expected
        );
    }
    println!("monitor and audit received [1, 2, 3]; periodic timer cancelled");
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
