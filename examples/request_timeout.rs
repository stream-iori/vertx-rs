//! 请求超时后，已经入队的消息仍可读取，迟到回复得到 ReplyClosed。
//! cargo run --example request_timeout
mod support;

use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{IncomingRequest, RequestAddress, RequestOptions, Result, Vertx, VertxError};

const LOOKUP: RequestAddress<Lookup, u32> = RequestAddress::new("lookup");

enum Lookup {
    HoldFirst {
        started: oneshot::Sender<()>,
        release: oneshot::Receiver<()>,
    },
    ReportLateReply(oneshot::Sender<Result<()>>),
}

async fn handle_lookup(request: IncomingRequest<Lookup, u32>) -> Result<()> {
    let (lookup, _, reply) = request.into_parts();
    match lookup {
        Lookup::HoldFirst { started, release } => {
            started
                .send(())
                .map_err(|_| support::channel_closed("first request startup"))?;
            release
                .await
                .map_err(|_| support::channel_closed("first request release"))?;
            reply.reply(0)
        }
        Lookup::ReportLateReply(report) => report
            .send(reply.reply(42))
            .map_err(|_| support::channel_closed("late reply report")),
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    let bus = vertx.event_bus();
    vertx
        .run_on_context(|vertx| async move {
            vertx
                .event_bus()
                .consumer(&LOOKUP)?
                .handler(handle_lookup)?;
            Ok(())
        })?
        .await?;

    // 先启动第一条请求，等它占住订阅的串行处理名额。
    let (started, first_started) = oneshot::channel();
    let (release_first, release) = oneshot::channel();
    let first_bus = bus.clone();
    let first_request = tokio::spawn(async move {
        first_bus
            .request(&LOOKUP, Lookup::HoldFirst { started, release })
            .await
    });
    first_started
        .await
        .map_err(|_| support::channel_closed("first request startup"))?;

    // 第二条请求在邮箱里等待，调用方先等到超时。
    let (report, late_reply) = oneshot::channel();
    let timeout = Duration::from_millis(30);
    let result = bus
        .request_with(
            &LOOKUP,
            Lookup::ReportLateReply(report),
            RequestOptions::new().with_timeout(timeout),
        )
        .await;
    assert!(matches!(result, Err(VertxError::Timeout(limit)) if limit == timeout));
    println!("caller: the queued request timed out");

    // 放行第一条，再观察第二条的迟到回复。
    release_first
        .send(())
        .map_err(|_| support::channel_closed("first request release"))?;
    let first_response = first_request.await??;
    assert_eq!(first_response, 0);
    assert!(matches!(
        late_reply
            .await
            .map_err(|_| support::channel_closed("late reply report"))?,
        Err(VertxError::ReplyClosed)
    ));
    println!("consumer: processed the queued request; reply returned ReplyClosed");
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
