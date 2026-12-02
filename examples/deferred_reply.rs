//! 从请求取出回复句柄，等 Worker 完成计算后附带关联 header 回复。
//! cargo run --example deferred_reply
mod support;

use vertx_rs::{
    DeliveryOptions, EventBus, RequestAddress, RequestMessage, RequestOptions, ResponseMessage,
    Result, Verticle, Vertx,
};

const TRANSFORM: RequestAddress<String, String> = RequestAddress::new("transform");
const CORRELATION_ID: &str = "correlation-id";

struct Transformer;

impl Verticle for Transformer {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let instance = vertx.clone();
        vertx
            .event_bus()
            .consumer(&TRANSFORM)?
            .handler(move |request| {
                let instance = instance.clone();
                async move {
                    // let processing = handle_transform(&instance, request);
                    // processing.await
                    handle_transform(&instance, request).await
                }
            })?;
        Ok(())
    }
}

async fn handle_transform(vertx: &Vertx, request: RequestMessage<String, String>) -> Result<()> {
    let (body, headers, reply) = request.into_parts();
    let Some(correlation) = headers.get(CORRELATION_ID) else {
        return support::ignore_late_reply(reply.fail(400, "missing correlation-id"));
    };

    // 把同步计算交给 Worker，处理器持有回复句柄并异步等待结果。
    // let work = vertx.execute_blocking(move || Ok(transform(&body)));
    // let work_result = work.await;
    // let response = work_result?;
    let response = vertx.execute_blocking(move || Ok(transform(&body))).await?;
    let options = DeliveryOptions::new().header(CORRELATION_ID, correlation);
    support::ignore_late_reply(reply.reply_with(response, options))
}

fn transform(body: &str) -> String {
    let hash = body.bytes().cycle().take(100_000).fold(0u64, |hash, byte| {
        hash.rotate_left(5).wrapping_add(u64::from(byte))
    });
    format!("{}:{hash:016x}", body.to_uppercase())
}

async fn request_transform(bus: &EventBus, word: &str) -> Result<()> {
    let correlation = "job-0";
    let options = RequestOptions::new().header(CORRELATION_ID, correlation);
    // let request = bus.request_message_with(&TRANSFORM, word.to_owned(), options);
    // let reply_result = request.await;
    // let response: ResponseMessage<String> = reply_result?;
    let response: ResponseMessage<String> = bus
        .request_message_with(&TRANSFORM, word.to_owned(), options)
        .await?;
    assert_eq!(response.body(), &transform(word));
    assert_eq!(response.headers().get(CORRELATION_ID), Some(correlation));
    println!("{correlation}: {}", response.body());
    Ok(())
}

async fn run(vertx: &Vertx) -> Result<()> {
    // let deployment = vertx.deploy(|| Transformer);
    // let deployment_result = deployment.await;
    // deployment_result?;
    vertx.deploy(|| Transformer).await?;
    let bus = vertx.event_bus();
    // let request = request_transform(&bus, "alpha");
    // request.await
    request_transform(&bus, "alpha").await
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
