//! 每隔 10 毫秒广播一次心跳，两个订阅者都能收到。
//! cargo run --example timers

use std::time::Duration;
use tokio::time::{self, MissedTickBehavior};
use vertx_rs::eventbus::MessageAddress;
use vertx_rs::{Result, Vertx};

const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");

async fn run(vertx: &Vertx) -> Result<()> {
    let event_bus = vertx.event_bus();
    let heartbeat = vertx.spawn(async move {
        // 同一个地址，两个独立的邮箱。
        let mut monitor = event_bus.consumer(&HEARTBEAT)?.receiver()?;
        let mut audit = event_bus.consumer(&HEARTBEAT)?.receiver()?;

        let sender = event_bus.sender(&HEARTBEAT).with_header("source", "timer");
        let period = Duration::from_millis(10);
        let mut ticks = time::interval_at(time::Instant::now() + period, period);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);

        for n in 1..=3 {
            ticks.tick().await;
            let report = sender.publish(n)?;
            assert_eq!(report.enqueued, 2);

            let first = monitor.recv().await?.expect("监控邮箱已收到心跳");
            let second = audit.recv().await?.expect("审计邮箱已收到心跳");
            assert_eq!(first.headers().get("source"), Some("timer"));
            assert_eq!(second.headers(), first.headers());
            assert_eq!((first.into_body(), second.into_body()), (n, n));
            println!("心跳 {n} → 监控、审计各收到一条");
        }
        Ok(())
    })?;
    heartbeat.await?
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
