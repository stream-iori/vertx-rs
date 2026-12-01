//! 注册周期回调广播三次心跳，两个订阅者收到相同的序列。
//! cargo run --example timers
mod support;

use std::time::Duration;
use tokio::sync::mpsc;
use vertx_rs::{EventBus, MessageAddress, PublishReport, Result, TimerHandle, Vertx, VertxError};

const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
const SEQUENCES: [u32; 3] = [1, 2, 3];
const PERIOD: Duration = Duration::from_millis(10);

fn subscribe(bus: &EventBus) -> Result<mpsc::UnboundedReceiver<u32>> {
    let (record, received) = mpsc::unbounded_channel();
    bus.consumer(&HEARTBEAT)?.handler(move |message| {
        let result = record
            .send(message.into_body())
            .map_err(|_| support::channel_closed("heartbeat observation"));
        std::future::ready(result)
    })?;
    Ok(received)
}

fn start_broadcast(vertx: &Vertx) -> Result<TimerHandle> {
    let mut sequences = SEQUENCES.into_iter();
    vertx.set_periodic(PERIOD, PERIOD, move |vertx| {
        let next = sequences.next();
        async move {
            if let Some(sequence) = next {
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
        }
    })
}

async fn run(vertx: &Vertx) -> Result<()> {
    let (mut monitor, mut audit) = vertx
        .run_on_context(|vertx| async move {
            let bus = vertx.event_bus();
            Ok((subscribe(&bus)?, subscribe(&bus)?))
        })?
        .await?;

    let heartbeat = start_broadcast(vertx)?;
    println!("periodic timer registered");
    for sequence in SEQUENCES {
        assert_eq!(monitor.recv().await, Some(sequence));
        assert_eq!(audit.recv().await, Some(sequence));
    }

    heartbeat.cancel();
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
    support::run_and_close(&vertx, run(&vertx)).await
}
