//! 注册周期回调广播三次心跳，两个订阅者收到相同的序列。
//! cargo run --example timers
mod support;

use std::{sync::Arc, time::Duration};
use support::batch::Batch;
use vertx_rs::{
    EventBus, MessageAddress, PublishReport, RequestAddress, Result, TimerHandle, Verticle, Vertx,
    VertxError,
};

const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
const MONITOR: RequestAddress<(), Vec<u32>> = RequestAddress::new("heartbeat.monitor");
const AUDIT: RequestAddress<(), Vec<u32>> = RequestAddress::new("heartbeat.audit");
const SEQUENCES: [u32; 3] = [1, 2, 3];
const PERIOD: Duration = Duration::from_millis(10);

struct HeartbeatSubscribers;

impl Verticle for HeartbeatSubscribers {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let bus = vertx.event_bus();
        subscribe(&bus, &MONITOR)?;
        subscribe(&bus, &AUDIT)
    }
}

fn subscribe(bus: &EventBus, observations: &RequestAddress<'_, (), Vec<u32>>) -> Result<()> {
    let batch = Arc::new(Batch::new(SEQUENCES.len()));
    let beats = batch.clone();
    bus.consumer(&HEARTBEAT)?
        .handler(move |message| beats.record(message.into_body()))?;
    bus.request_consumer(observations)?
        .handler(move |request| batch.collect(request.into_parts().2))?;
    Ok(())
}

fn start_broadcast(vertx: &Vertx) -> Result<TimerHandle> {
    let mut sequences = SEQUENCES.into_iter();
    vertx.set_periodic(PERIOD, PERIOD, move |vertx| {
        if let Some(sequence) = sequences.next() {
            let report = vertx.event_bus().publish(&HEARTBEAT, sequence)?;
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

    heartbeat.cancel();
    // let timer_result = heartbeat.await;
    // assert!(matches!(timer_result, Err(VertxError::TimerCancelled)));
    assert!(matches!(heartbeat.await, Err(VertxError::TimerCancelled)));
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
    // let scenario = run(&vertx);
    // let run_and_close = support::run_and_close(&vertx, scenario);
    // run_and_close.await
    support::run_and_close(&vertx, run(&vertx)).await
}
