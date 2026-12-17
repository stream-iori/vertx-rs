//! 邮箱满时，广播会跳过它，try_send 把原消息交还给调用方。
//! cargo run --example bounded_mailbox

use vertx_rs::{
    Result, Vertx,
    eventbus::{MessageAddress, TrySendError},
};

const MAILBOX: MessageAddress<u32> = MessageAddress::new("mailbox");

async fn run(vertx: &Vertx) -> Result<()> {
    let event_bus = vertx.event_bus();
    let task = vertx.spawn(async move {
        let mut inbox = event_bus.receiver_with_capacity(&MAILBOX, 1)?;
        let sender = event_bus.sender(&MAILBOX).with_header("source", "sensor");

        // 先预留唯一的空位，再发送第一条消息。
        let permit = sender.reserve().await?;
        permit.send(1)?;

        let report = event_bus.publish(&MAILBOX, 99)?;
        assert_eq!((report.enqueued, report.dropped), (0, 1));
        println!("邮箱已满，广播 99 被跳过");

        let Err(TrySendError::Full(value)) = sender.try_send(2) else {
            panic!("邮箱里还有消息 1，应该返回 Full");
        };

        // 读走 1 后有了空位，重试刚才没发出去的 2。
        let first = inbox.recv().await?.expect("已发送第一条消息");
        assert_eq!(first.headers().get("source"), Some("sensor"));
        sender.send(value).await?;
        let second = inbox.recv().await?.expect("已发送第二条消息");
        let values = [first.into_body(), second.into_body()];
        assert_eq!(values, [1, 2]);
        println!("重试成功，收到 {values:?}");
        Ok(())
    })?;
    task.await?
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
