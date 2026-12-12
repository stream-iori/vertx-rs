//! 用 Tokio 周期任务广播三次心跳，两个订阅者收到相同的序列。
//! cargo run --example timers
mod support;

use std::{sync::Arc, time::Duration};
use support::batch::Batch;
use vertx_rs::{
    Result, Verticle, Vertx, VertxRuntime, eventbus::MessageAddress, eventbus::PublishReport,
    eventbus::RequestAddress, task::JoinHandle,
};

const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
const MONITOR: RequestAddress<(), Vec<u32>> = RequestAddress::new("heartbeat.monitor");
const AUDIT: RequestAddress<(), Vec<u32>> = RequestAddress::new("heartbeat.audit");
const SEQUENCES: [u32; 3] = [1, 2, 3];
const PERIOD: Duration = Duration::from_millis(10);

struct HeartbeatSubscribers;

impl Verticle for HeartbeatSubscribers {
    async fn start(&mut self, vertx: &vertx_rs::LocalContext) -> Result<()> {
        subscribe(vertx, &MONITOR)?;
        subscribe(vertx, &AUDIT)
    }
}

fn subscribe(
    bus: &vertx_rs::LocalContext,
    observations: &RequestAddress<'_, (), Vec<u32>>,
) -> Result<()> {
    let batch = Arc::new(Batch::new(SEQUENCES.len()));
    let beats = batch.clone();
    bus.consumer(&HEARTBEAT)?
        .handler(move |message| beats.record(message.into_body()))?;
    bus.request_consumer(observations)?
        .handler(move |request| batch.collect(request.into_parts().2))?;
    Ok(())
}

fn start_broadcast(vertx: &Vertx) -> Result<JoinHandle<Result<()>>> {
    let vx = vertx.clone();
    vertx.spawn(async move {
        let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + PERIOD, PERIOD);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        for sequence in SEQUENCES {
            if vx.until_stopping(ticks.tick()).await.is_none() {
                break;
            }
            let report = vx.event_bus().publish(&HEARTBEAT, sequence)?;
            assert_eq!(
                report,
                PublishReport {
                    enqueued: 2,
                    dropped: 0
                }
            );
        }
        Ok(())
    })
}

async fn run(vertx: &Vertx) -> Result<()> {
    vertx.deploy(HeartbeatSubscribers).await?;
    let heartbeat = start_broadcast(vertx)?;
    println!("periodic timer registered");
    let bus = vertx.event_bus();
    assert_eq!(bus.request(&MONITOR, ()).await?, SEQUENCES);
    assert_eq!(bus.request(&AUDIT, ()).await?, SEQUENCES);

    heartbeat.await??;
    println!("monitor and audit received [1, 2, 3]");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let mut runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    support::run_and_close(&mut runtime, run).await
}
