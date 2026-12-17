//! 调用方超时后，已经入队的请求仍会执行，迟到回复得到 ReplyClosed。
//! cargo run --example request_timeout

use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{
    Result, Vertx, VertxError,
    eventbus::{Request, RequestAddress, RequestOptions},
};

const LOOKUP: RequestAddress<Lookup, u32> = RequestAddress::new("lookup");

// 通道只控制示例的先后顺序，无需猜测服务处理一次请求要多久。
enum Lookup {
    Hold {
        started: oneshot::Sender<()>,
        resume: oneshot::Receiver<()>,
    },
    CheckReply(oneshot::Sender<Result<()>>),
}

async fn handle(request: Request<Lookup, u32>) -> Result<()> {
    let (command, reply_sender) = request.into_body_and_reply();
    match command {
        Lookup::Hold { started, resume } => {
            let _ = started.send(());
            resume
                .await
                .map_err(|_| VertxError::Other("应用已退出".into()))?;
            reply_sender.send(0)
        }
        Lookup::CheckReply(report) => {
            assert!(reply_sender.is_closed());
            let _ = report.send(reply_sender.send(42));
            Ok(())
        }
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    let event_bus = vertx.event_bus();
    vertx
        .deployer()
        .start(async move |_| {
            event_bus.on_request(&LOOKUP, handle)?;
            Ok(())
        })
        .await?;

    let event_bus = vertx.event_bus();
    let (started, ready) = oneshot::channel();
    let (release, resume) = oneshot::channel();
    let (report, late_reply) = oneshot::channel();

    let first = event_bus.request(&LOOKUP, Lookup::Hold { started, resume });
    let second = async {
        // 处理器默认串行。第一条请求占住处理器，第二条只能排队。
        ready.await.expect("第一条请求已进入处理器");
        let limit = Duration::from_millis(30);
        let options = RequestOptions::new().with_timeout(limit);
        let result = event_bus
            .request_with_options(&LOOKUP, Lookup::CheckReply(report), options)
            .await;
        assert!(matches!(result, Err(VertxError::RequestTimeout(t)) if t == limit));
        println!("第二条请求在队列里超时");
        release
            .send(())
            .map_err(|_| VertxError::Other("服务已退出".into()))
    };

    let (value, ()) = tokio::try_join!(first, second)?;
    assert_eq!(value, 0);
    assert!(matches!(late_reply.await, Ok(Err(VertxError::ReplyClosed))));
    println!("处理器仍收到第二条请求，回复得到 ReplyClosed");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
