//! 用 Tokio 周期任务广播三次心跳，两个订阅者收到相同的序列。
//! cargo run --example timers

mod support;

use std::{sync::Arc, time::Duration};
use support::batch::Batch;
use vertx_rs::{
    EventLoopContext, Result, Verticle, Vertx, VertxRuntime, eventbus::MessageAddress,
    eventbus::PublishReport, eventbus::RequestAddress, task::JoinHandle,
};

const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
const MONITOR: RequestAddress<(), Vec<u32>> = RequestAddress::new("heartbeat.monitor");
const AUDIT: RequestAddress<(), Vec<u32>> = RequestAddress::new("heartbeat.audit");
const SEQUENCES: [u32; 3] = [1, 2, 3];
const PERIOD: Duration = Duration::from_millis(10);

struct HeartbeatSubscribers;

impl Verticle for HeartbeatSubscribers {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        subscribe(ctx, &MONITOR)?;
        subscribe(ctx, &AUDIT)
    }
}

fn subscribe(
    ctx: &EventLoopContext,
    observations: &RequestAddress<'_, (), Vec<u32>>,
) -> Result<()> {
    let event_bus = ctx.vertx().event_bus();
    let batch = Arc::new(Batch::new(SEQUENCES.len()));
    let beats = batch.clone();
    event_bus.on_message(&HEARTBEAT, move |message| beats.record(message.into_body()))?;
    event_bus.on_request(observations, move |request| {
        batch.collect(request.into_reply_sender())
    })?;
    Ok(())
}

fn start_broadcast(vertx: &Vertx) -> Result<JoinHandle<Result<()>>> {
    let owner = vertx.clone();
    let event_bus = vertx.event_bus();
    vertx.spawn(async move {
        let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + PERIOD, PERIOD);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        for sequence in SEQUENCES {
            if owner.run_until_stopping(ticks.tick()).await.is_none() {
                break;
            }
            let report = event_bus.publish(&HEARTBEAT, sequence)?;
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
    let event_bus = vertx.event_bus();
    assert_eq!(event_bus.request(&MONITOR, ()).await?, SEQUENCES);
    assert_eq!(event_bus.request(&AUDIT, ()).await?, SEQUENCES);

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
