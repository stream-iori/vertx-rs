//! 在 Verticle 的 EventLoop 上等定时器触发，再附带关联 header 回复。
//! cargo run --example deferred_reply

mod support;

use std::time::Duration;
use vertx_rs::{
    ContextHandle, EventLoopContext, Result, Verticle, Vertx, VertxRuntime,
    eventbus::EventBus,
    eventbus::RequestAddress,
    eventbus::{DeliveryOptions, Request, RequestOptions, Response},
};

const TRANSFORM: RequestAddress<String, String> = RequestAddress::new("transform");
const CORRELATION_ID: &str = "correlation-id";
const REPLY_DELAY: Duration = Duration::from_millis(100);

struct Transformer;

impl Verticle for Transformer {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let context_handle = ctx.handle();
        ctx.vertx()
            .event_bus()
            .on_request(&TRANSFORM, move |request| {
                let context_handle = context_handle.clone();
                async move { handle_transform(&context_handle, request).await }
            })?;
        Ok(())
    }
}

async fn handle_transform(
    context_handle: &ContextHandle,
    request: Request<String, String>,
) -> Result<()> {
    let (body, headers, reply_sender) = request.into_parts();
    let Some(correlation) = headers.get(CORRELATION_ID) else {
        return support::ignore_late_reply(reply_sender.fail(400, "missing correlation-id"));
    };

    let event_loop_thread = std::thread::current().id();
    // 处理器保留 reply_sender，等待期间 EventLoop 可以运行其他任务。
    if context_handle
        .run_until_stopping(tokio::time::sleep(REPLY_DELAY))
        .await
        .is_none()
    {
        return Ok(());
    }
    assert_eq!(std::thread::current().id(), event_loop_thread);

    let response = body.to_uppercase();
    let options = DeliveryOptions::new().with_header(CORRELATION_ID, correlation);
    support::ignore_late_reply(reply_sender.send_with_options(response, options))
}

async fn request_transform(event_bus: &EventBus, word: &str) -> Result<()> {
    let correlation = "job-0";
    let options = RequestOptions::new().with_header(CORRELATION_ID, correlation);

    let response: Response<String> = event_bus
        .request_full_with_options(&TRANSFORM, word.to_owned(), options)
        .await?;
    assert_eq!(response.body(), &word.to_uppercase());
    assert_eq!(response.headers().get(CORRELATION_ID), Some(correlation));
    println!("{correlation}: {}", response.body());
    Ok(())
}

async fn run(vertx: &Vertx) -> Result<()> {
    vertx.deploy(Transformer).await?;
    let event_bus = vertx.event_bus();

    request_transform(&event_bus, "alpha").await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let mut runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    support::run_and_close(&mut runtime, run).await
}
