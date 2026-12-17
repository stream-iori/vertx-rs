//! 调用方取消请求，处理方通过 ReplySender::closed 感知取消。
//! cargo run --example request_cancellation

use vertx_rs::{Result, Vertx, eventbus::RequestAddress, task::JoinError};

const JOB: RequestAddress<(), ()> = RequestAddress::new("job");

async fn run(vertx: &Vertx) -> Result<()> {
    let event_bus = vertx.event_bus();
    let client = vertx.clone();
    let task = vertx.spawn(async move {
        let mut inbox = event_bus.receiver(&JOB)?;
        let caller = client.spawn(async move { event_bus.request(&JOB, ()).await })?;

        // 等收到请求再取消，保证调用方正在等回复。
        let request = inbox.recv().await?.expect("邮箱仍然开放");
        let mut reply = request.into_reply_sender();
        caller.abort();

        reply.closed().await;
        assert!(matches!(caller.await, Err(JoinError::Cancelled)));
        println!("请求已取消");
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
