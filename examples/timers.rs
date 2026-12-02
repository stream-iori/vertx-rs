//! 注册周期回调广播三次心跳，两个订阅者收到相同的序列。
//! cargo run --example timers
mod support;

use std::time::Duration;
use tokio::sync::mpsc;
use vertx_rs::{
    EventBus, MessageAddress, PublishReport, Result, TimerHandle, Verticle, Vertx, VertxError,
};

const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
const SEQUENCES: [u32; 3] = [1, 2, 3];
const PERIOD: Duration = Duration::from_millis(10);

struct HeartbeatSubscribers {
    monitor: mpsc::UnboundedSender<u32>,
    audit: mpsc::UnboundedSender<u32>,
}

impl Verticle for HeartbeatSubscribers {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let bus = vertx.event_bus();
        subscribe(&bus, self.monitor.clone())?;
        subscribe(&bus, self.audit.clone())
    }
}

fn subscribe(bus: &EventBus, record: mpsc::UnboundedSender<u32>) -> Result<()> {
    // let consumer_result = bus.consumer(&HEARTBEAT);
    // let consumer = consumer_result?;
    // let subscription_result = consumer.handler(move |message| {
    //     record
    //         .send(message.into_body())
    //         .map_err(|_| support::channel_closed("heartbeat observation"))
    // });
    // subscription_result?;
    bus.consumer(&HEARTBEAT)?.handler(move |message| {
        record
            .send(message.into_body())
            .map_err(|_| support::channel_closed("heartbeat observation"))
    })?;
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
    let (record_monitor, mut monitor) = mpsc::unbounded_channel();
    let (record_audit, mut audit) = mpsc::unbounded_channel();
    let subscribers = HeartbeatSubscribers {
        monitor: record_monitor,
        audit: record_audit,
    };
    // let deployment = vertx.deploy(|| subscribers);
    // let deployment_result = deployment.await;
    // deployment_result?;
    vertx.deploy(|| subscribers).await?;

    let heartbeat = start_broadcast(vertx)?;
    println!("periodic timer registered");
    for sequence in SEQUENCES {
        // let monitor_receive = monitor.recv();
        // let monitored = monitor_receive.await;
        // assert_eq!(monitored, Some(sequence));
        assert_eq!(monitor.recv().await, Some(sequence));

        // let audit_receive = audit.recv();
        // let audited = audit_receive.await;
        // assert_eq!(audited, Some(sequence));
        assert_eq!(audit.recv().await, Some(sequence));
    }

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
