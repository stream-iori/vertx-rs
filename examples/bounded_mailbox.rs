//! 用容量为 1 的邮箱观察 send 等空位和 publish 跳过满邮箱。
//! cargo run --example bounded_mailbox

use tokio::sync::oneshot;
use vertx_rs::{Result, Vertx, VertxError, eventbus::MessageAddress};

const MAILBOX: MessageAddress<u32> = MessageAddress::new("mailbox");

async fn run(vertx: &Vertx) -> Result<()> {
    let (release, resume) = oneshot::channel();
    let (send, receive) = oneshot::channel();
    let event_bus = vertx.event_bus();
    vertx
        .deployer()
        .start(async move |ctx| {
            let mut inbox = event_bus.subscribe_with_capacity(&MAILBOX, 1)?;
            let task = ctx.spawn(async move {
                // 先暂停读取，让应用填满邮箱。
                resume
                    .await
                    .map_err(|_| VertxError::Other("应用已退出".into()))?;
                let mut values = Vec::new();
                while values.len() < 2 {
                    let Some(message) = inbox.recv().await? else {
                        break;
                    };
                    values.push(message.into_body());
                }
                Ok::<_, VertxError>(values)
            })?;
            send.send(task)
                .map_err(|_| VertxError::Other("应用已退出".into()))
        })
        .await?;

    let event_bus = vertx.event_bus();
    let sender = event_bus.sender(&MAILBOX);
    let permit = sender.reserve().await?;
    assert_eq!(vertx.diagnostics_snapshot().reserved_slots, 1);
    permit.send(1)?;
    let report = event_bus.publish(&MAILBOX, 99)?;
    assert_eq!((report.enqueued, report.dropped), (0, 1));
    println!("publish(99) 跳过满邮箱，dropped={}", report.dropped);

    // 先 poll 发送，再观察等待人数，最后放行消费者。
    let send_second = event_bus.send(&MAILBOX, 2);
    let inspect = async {
        let waiting = vertx.diagnostics_snapshot().waiting_senders;
        assert_eq!(waiting, 1);
        println!("send(2) 等待空位，waiting_senders={waiting}");
        release
            .send(())
            .map_err(|_| VertxError::Other("消费者已退出".into()))
    };
    tokio::try_join!(biased; send_second, inspect)?;

    let task = receive.await.expect("部署启动时已发送任务句柄");
    let values = task.await??;
    assert_eq!(values, [1, 2]);
    println!("恢复读取后收到 {values:?}");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
