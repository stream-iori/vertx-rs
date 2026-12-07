//! 请求超时后，已经入队的消息仍可读取，迟到回复得到 ReplyClosed。
//! cargo run --example request_timeout
mod support;

use std::{sync::Arc, time::Duration};
use tokio::sync::{Barrier, oneshot};
use vertx_rs::{
    ConsumerOptions, RequestAddress, RequestMessage, RequestOptions, Result, Verticle, Vertx,
    VertxError,
};

const LOOKUP: RequestAddress<Lookup, u32> = RequestAddress::new("lookup");

enum Lookup {
    HoldFirst(Arc<Barrier>),
    ReportLateReply(oneshot::Sender<Result<()>>),
}

struct LookupService;

impl Verticle for LookupService {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let bus = vertx.event_bus();
        let consumer =
            bus.request_consumer_with(&LOOKUP, ConsumerOptions::new().with_max_in_flight(1))?;
        consumer.processor(handle_lookup)?;
        Ok(())
    }
}

async fn handle_lookup(request: RequestMessage<Lookup, u32>) -> Result<()> {
    let (lookup, _, reply) = request.into_parts();
    match lookup {
        Lookup::HoldFirst(first_request_barrier) => {
            // 与 run 第一次碰头，确认第一条已开始处理。
            // let confirm_first_started = first_request_barrier.wait();
            // confirm_first_started.await;
            first_request_barrier.wait().await;

            // 与 run 第二次碰头，再回复第一条。
            // let wait_for_second_timeout = first_request_barrier.wait();
            // wait_for_second_timeout.await;
            first_request_barrier.wait().await;
            reply.reply(0)
        }
        Lookup::ReportLateReply(report) => report
            .send(reply.reply(42))
            .map_err(|_| support::channel_closed("late reply report")),
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    // 旧 API 的链式写法，供对照。现在在 LookupService::start 中注册处理器。
    // let bus = vertx.event_bus();
    // vertx
    //     .run_on_context(|vertx| async move {
    //         vertx
    //             .event_bus()
    //             .request_consumer_with(&LOOKUP, ConsumerOptions::new().with_max_in_flight(1))?
    //             .processor(handle_lookup)?;
    //         Ok(())
    //     })?
    //     .await?;

    // deploy 成功时，LookupService::start 已完成注册。
    // let deployment = vertx.deploy(LookupService);
    // let deployment_result = deployment.await;
    // deployment_result?;
    vertx.deploy(LookupService).await?;

    let bus = vertx.event_bus();
    // 调用方和第一条请求的处理器共用一个 Barrier。每次都等两边到齐。
    let first_request_barrier = Arc::new(Barrier::new(2));
    let first_lookup = Lookup::HoldFirst(first_request_barrier.clone());
    let first_bus = bus.clone();
    // let first_request = tokio::spawn(async move {
    //     let request = first_bus.request(&LOOKUP, first_lookup);
    //     request.await
    // });
    let first_request = tokio::spawn(async move { first_bus.request(&LOOKUP, first_lookup).await });
    // 第一次碰头后，第一条已占住串行处理名额。
    // let wait_for_first_started = first_request_barrier.wait();
    // wait_for_first_started.await;
    first_request_barrier.wait().await;

    // 第二条请求在邮箱里等待，调用方先等到超时。
    let (report, late_reply) = oneshot::channel();
    let timeout = Duration::from_millis(30);
    let lookup = Lookup::ReportLateReply(report);
    let options = RequestOptions::new().with_timeout(timeout);
    // let request = bus.request_with(&LOOKUP, lookup, options);
    // let result = request.await;
    let result = bus.request_with(&LOOKUP, lookup, options).await;
    assert!(matches!(result, Err(VertxError::Timeout(limit)) if limit == timeout));
    println!("caller: the queued request timed out");

    // 第二次碰头让第一条回复，再观察第二条的迟到回复。
    // let release_first_request = first_request_barrier.wait();
    // release_first_request.await;
    first_request_barrier.wait().await;

    // let first_task_result = first_request.await;
    // let first_reply_result = first_task_result?; // Tokio 任务本身是否正常结束。
    // let first_response = first_reply_result?; // EventBus 请求是否成功。
    let first_response = first_request.await??;
    assert_eq!(first_response, 0);
    // let report_result = late_reply.await;
    // let late_reply_result =
    //     report_result.map_err(|_| support::channel_closed("late reply report"))?;
    let late_reply_result = late_reply
        .await
        .map_err(|_| support::channel_closed("late reply report"))?;
    assert!(matches!(late_reply_result, Err(VertxError::ReplyClosed)));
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
    // let scenario = run(&vertx);
    // let run_and_close = support::run_and_close(&vertx, scenario);
    // run_and_close.await
    support::run_and_close(&vertx, run(&vertx)).await
}
