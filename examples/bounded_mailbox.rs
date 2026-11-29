//! 满队列：try_send 报错，send 等待，publish 丢弃。
//! cargo run --example bounded_mailbox
//! 手动 poll 和接收控制时序；无需靠 sleep 观察背压。
mod support;
use vertx_rs::{ConsumerOptions, MessageAddress, PublishReport, Result, Vertx, VertxError};

const MAILBOX: MessageAddress<u32> = MessageAddress::new("mailbox");

async fn run(vx: &Vertx) -> Result<()> {
    let bus = vx.event_bus();
    let mut inbox = bus.consumer_with(&MAILBOX, ConsumerOptions::new().with_capacity(1))?;
    bus.try_send(&MAILBOX, 1)?;
    assert!(matches!(
        bus.try_send(&MAILBOX, 2),
        Err(VertxError::QueueFull(_))
    ));
    println!("try_send: QueueFull");

    let mut send = Box::pin(bus.send(&MAILBOX, 3));
    assert!(futures::poll!(send.as_mut()).is_pending());
    assert_eq!(vx.diagnostics().waiting_senders, 1);
    println!("send: Pending; waiting_senders=1");

    let report = bus.publish(&MAILBOX, 99)?;
    assert_eq!(
        report,
        PublishReport {
            enqueued: 0,
            dropped: 1
        }
    );
    println!("publish: dropped one full-queue delivery");

    assert_eq!(
        inbox
            .recv()
            .await?
            .expect("the first message was enqueued")
            .into_body(),
        1
    );
    send.await?;
    assert_eq!(
        inbox
            .recv()
            .await?
            .expect("the waiting send completed")
            .into_body(),
        3
    );
    assert_eq!(vx.diagnostics().waiting_senders, 0);
    assert_eq!(vx.diagnostics().queued_messages, 0);
    println!("received [1, 3]; send completed after capacity was freed");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()?;
    let outcome = support::bounded(run(&vx)).await;
    support::finish(&vx, outcome).await
}
