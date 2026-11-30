//! 满队列：try_send 报错，send 等待，publish 丢弃。
//! cargo run --example bounded_mailbox
//! 用信号暂停第一条消息的处理，观察后续投递的背压。
mod support;
use tokio::sync::oneshot;
use vertx_rs::{ConsumerOptions, MessageAddress, PublishReport, Result, Vertx, VertxError};

const MAILBOX: MessageAddress<u32> = MessageAddress::new("mailbox");

async fn run(vx: &Vertx) -> Result<()> {
    let bus = vx.event_bus();
    let (entered, handling) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    let (received, completed) = oneshot::channel();
    vx.run_on_context(move |vertx| async move {
        let mut first = Some((entered, gate));
        let mut received = Some(received);
        let mut values = Vec::new();
        vertx
            .event_bus()
            .consumer_with(&MAILBOX, ConsumerOptions::new().with_capacity(1))?
            .handler(move |message| {
                let pause = first.take();
                if pause.is_none() {
                    values.push(message.into_body());
                    if values.len() == 2 {
                        received
                            .take()
                            .expect("one batch")
                            .send(std::mem::take(&mut values))
                            .ok();
                    }
                }
                async move {
                    if let Some((entered, gate)) = pause {
                        entered.send(()).map_err(|_| VertxError::ReplyClosed)?;
                        gate.await.map_err(|_| VertxError::ReplyClosed)?;
                    }
                    Ok(())
                }
            })?;
        Ok(())
    })?
    .await?;
    bus.send(&MAILBOX, 0).await?;
    handling.await.map_err(|_| VertxError::ReplyClosed)?;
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

    release.send(()).map_err(|_| VertxError::ReplyClosed)?;
    send.await?;
    assert_eq!(
        completed.await.map_err(|_| VertxError::ReplyClosed)?,
        [1, 3]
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
