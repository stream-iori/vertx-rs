//! 等待三次周期 tick 并广播心跳，两个订阅者收到相同的序列。
//! cargo run --example timers
mod support;

use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{MessageAddress, Result, Vertx, VertxError};

const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");

fn observe(vertx: &Vertx) -> Result<oneshot::Receiver<Vec<u32>>> {
    let (observed, finished) = oneshot::channel();
    let mut observed = Some(observed);
    let mut values = Vec::new();
    vertx
        .event_bus()
        .consumer(&HEARTBEAT)?
        .handler(move |message| {
            values.push(message.into_body());
            if values.len() == 3 {
                observed
                    .take()
                    .expect("three heartbeats")
                    .send(std::mem::take(&mut values))
                    .ok();
            }
            std::future::ready(Ok(()))
        })?;
    Ok(finished)
}

async fn run(vertx: &Vertx) -> Result<()> {
    let bus = vertx.event_bus();
    // 先订阅再广播。默认队列容量能容纳这三条消息。
    let (monitor, audit) = vertx
        .run_on_context(|vertx| async move { Ok((observe(&vertx)?, observe(&vertx)?)) })?
        .await?;

    let period = Duration::from_millis(10);
    let mut heartbeat = vertx.periodic(period, period)?;
    for sequence in 1..=3 {
        heartbeat.tick().await?;
        let report = bus.publish(&HEARTBEAT, sequence)?;
        assert_eq!(report.enqueued, 2);
        assert_eq!(report.dropped, 0);
    }
    heartbeat.cancel();
    assert!(matches!(
        heartbeat.tick().await,
        Err(VertxError::TimerCancelled)
    ));

    assert_eq!(
        monitor.await.map_err(|_| VertxError::ReplyClosed)?,
        [1, 2, 3]
    );
    assert_eq!(audit.await.map_err(|_| VertxError::ReplyClosed)?, [1, 2, 3]);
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
