//! 请求超时后，已经入队的消息仍可读取，迟到回复得到 ReplyClosed。
//! cargo run --example request_timeout
mod support;

use std::{sync::Arc, time::Duration};
use tokio::sync::{Barrier, oneshot};
use vertx_rs::{IncomingRequest, RequestAddress, RequestOptions, Result, Vertx, VertxError};

const LOOKUP: RequestAddress<Lookup, u32> = RequestAddress::new("lookup");

enum Lookup {
    HoldFirst(Arc<Barrier>),
    ReportLateReply(oneshot::Sender<Result<()>>),
}

async fn handle_lookup(request: IncomingRequest<Lookup, u32>) -> Result<()> {
    let (lookup, _, reply) = request.into_parts();
    match lookup {
        Lookup::HoldFirst(first_request_barrier) => {
            first_request_barrier.wait().await; // 确认第一条已开始处理。
            first_request_barrier.wait().await; // 等第二条请求超时。
            reply.reply(0)
        }
        Lookup::ReportLateReply(report) => report
            .send(reply.reply(42))
            .map_err(|_| support::channel_closed("late reply report")),
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    // 旧 API 的链式写法，供对照。现在用 spawn 提交任务，用 processor 注册异步处理器。
    // let bus = vertx.event_bus();
    // vertx
    //     .run_on_context(|vertx| async move {
    //         vertx
    //             .event_bus()
    //             .consumer(&LOOKUP)?
    //             .handler(handle_lookup)?;
    //         Ok(())
    //     })?
    //     .await?;

    // 提交注册任务，让 EventBus 在受管 Context 中注册处理器。
    let submission = vertx.spawn(|vertx| async move {
        let bus = vertx.event_bus();
        let consumer = bus.consumer(&LOOKUP)?;
        let _subscription = consumer.processor(handle_lookup)?;
        // 注册完成。订阅随实例管理，注册任务只需返回成功。
        Ok(())
    });

    // 先检查任务是否提交成功，再等待任务执行并检查注册结果。
    let registration_task = submission?;
    let registration_result = registration_task.await;
    registration_result?;

    let bus = vertx.event_bus();
    // 调用方和第一条请求的处理器共用一个 Barrier。每次都等两边到齐。
    let first_request_barrier = Arc::new(Barrier::new(2));
    let first_lookup = Lookup::HoldFirst(first_request_barrier.clone());
    let first_bus = bus.clone();
    let first_request = tokio::spawn(async move { first_bus.request(&LOOKUP, first_lookup).await });
    // 第一次碰头后，第一条已占住串行处理名额。
    first_request_barrier.wait().await;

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

    // 第二次碰头让第一条回复，再观察第二条的迟到回复。
    first_request_barrier.wait().await;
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
