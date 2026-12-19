//! 保留回复句柄，等定时器触发后再带上原来的关联消息头回复。
//! cargo run --example deferred_reply

use std::time::Duration;
use vertx_rs::eventbus::{DeliveryOptions, Request, RequestAddress};
use vertx_rs::{ContextHandle, EventLoopContext, Result, Verticle, Vertx};

const TRANSFORM: RequestAddress<String, String> = RequestAddress::new("transform");
const CORRELATION_ID: &str = "correlation-id";
const REPLY_DELAY: Duration = Duration::from_millis(100);

async fn handle_transform(request: Request<String, String>) -> Result<()> {
    let (body, headers, mut reply_sender) = request.into_parts();
    let Some(correlation) = headers.get(CORRELATION_ID) else {
        return reply_sender.fail(400, "missing correlation-id");
    };

    // 在等待期间，调用方取消请求或部署停止都能提前退出。
    let context = ContextHandle::try_current()?;
    tokio::select! {
        _ = reply_sender.wait_closed() => return Ok(()),
        _ = context.wait_for_stop_signal() => return Ok(()),
        _ = tokio::time::sleep(REPLY_DELAY) => {}
    }

    let response = body.to_uppercase();
    let options = DeliveryOptions::new().with_header(CORRELATION_ID, correlation);
    reply_sender.send_with_options(response, options)
}

struct Transform;

impl Verticle for Transform {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let event_bus = ctx.vertx().event_bus();
        // 一个请求等待定时器时，其他请求也能开始处理。
        event_bus
            .consumer(&TRANSFORM)?
            .queue_capacity(8)
            .max_concurrency(4)
            .register(handle_transform)?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    vertx.deploy(Transform).await?;

    let client = vertx
        .event_bus()
        .requester(&TRANSFORM)
        .with_header(CORRELATION_ID, "job-0");
    let response = client.request_full("alpha".to_owned()).await?;
    assert_eq!(response.body(), "ALPHA");
    assert_eq!(response.headers().get(CORRELATION_ID), Some("job-0"));
    println!("job-0: {}", response.body());
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
