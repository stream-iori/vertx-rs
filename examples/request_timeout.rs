//! 请求超时后，已经入队的消息仍可读取，迟到回复得到 ReplyClosed。
//! cargo run --example request_timeout
mod support;

use std::pin::pin;
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{RequestAddress, RequestOptions, Result, Vertx, VertxError};

const LOOKUP: RequestAddress<u32, u32> = RequestAddress::new("lookup");

async fn run(vertx: &Vertx) -> Result<()> {
    let bus = vertx.event_bus();
    let (entered, handling) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    let (reported, late_reply) = oneshot::channel();
    vertx
        .run_on_context(move |vertx| async move {
            let mut first = Some((entered, gate));
            let mut reported = Some(reported);
            vertx
                .event_bus()
                .consumer(&LOOKUP)?
                .handler(move |request| {
                    let pause = first.take();
                    let report = if pause.is_none() {
                        reported.take()
                    } else {
                        None
                    };
                    async move {
                        if let Some((entered, gate)) = pause {
                            entered.send(()).map_err(|_| VertxError::ReplyClosed)?;
                            gate.await.map_err(|_| VertxError::ReplyClosed)?;
                            return request.reply(0);
                        }
                        assert_eq!(*request.body(), 21);
                        let result = request.reply(42);
                        report.expect("one late reply").send(result).ok();
                        Ok(())
                    }
                })?;
            Ok(())
        })?
        .await?;

    // 第一条回调占着串行名额，下一条请求留在邮箱里。
    let mut first = pin!(bus.request(&LOOKUP, 0));
    assert!(futures::poll!(first.as_mut()).is_pending());
    handling.await.map_err(|_| VertxError::ReplyClosed)?;

    let timeout = Duration::from_millis(30);
    let result = bus
        .request_with(&LOOKUP, 21, RequestOptions::new().with_timeout(timeout))
        .await;
    assert!(matches!(result, Err(VertxError::Timeout(limit)) if limit == timeout));

    release.send(()).map_err(|_| VertxError::ReplyClosed)?;
    assert_eq!(first.await?, 0);
    assert!(matches!(
        late_reply.await.map_err(|_| VertxError::ReplyClosed)?,
        Err(VertxError::ReplyClosed)
    ));
    println!("request timed out; queued request survived; late reply was closed");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    let outcome = support::bounded(run(&vertx)).await;
    support::finish(&vertx, outcome).await
}
