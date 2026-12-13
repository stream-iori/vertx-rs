//! cargo run --example request_cancellation

use tokio::sync::oneshot;
use vertx_rs::{Result, VertxRuntime, eventbus::RequestAddress};

const JOB: RequestAddress<oneshot::Sender<()>, ()> = RequestAddress::new("job");

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::try_new()?;
    runtime
        .run(async |vertx| {
            let (cancelled, done) = oneshot::channel();
            vertx
                .deployer()
                .start(async move |ctx| {
                    let mut cancelled = Some(cancelled);
                    ctx.vertx().event_bus().on_request(&JOB, move |request| {
                        let cancelled = cancelled.take().expect("示例只发一次请求");
                        async move {
                            let (started, mut reply) = request.into_body_and_reply();
                            let _ = started.send(());
                            reply.closed().await;
                            let _ = cancelled.send(());
                            Ok(())
                        }
                    })?;
                    Ok(())
                })
                .await?;

            let event_bus = vertx.event_bus();
            let (started, ready) = oneshot::channel();
            // 处理器开始后退出 select，丢弃仍在等待回复的请求。
            tokio::select! {
                result = event_bus.request(&JOB, started) => panic!("意外完成 {result:?}"),
                result = ready => result.expect("处理器已启动"),
            }
            done.await.expect("处理器已观察到取消");
            println!("请求已取消");
            Ok(())
        })
        .await
}
