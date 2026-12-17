//! 保留回复句柄，等定时器触发后再带上原来的关联消息头回复。
//! cargo run --example deferred_reply

mod support;

use std::time::Duration;
use vertx_rs::{
    ContextHandle, Result, Vertx,
    eventbus::{DeliveryOptions, Request, RequestAddress},
};

const TRANSFORM: RequestAddress<String, String> = RequestAddress::new("transform");
const CORRELATION_ID: &str = "correlation-id";
const REPLY_DELAY: Duration = Duration::from_millis(100);

async fn handle_transform(request: Request<String, String>) -> Result<()> {
    let (body, headers, mut reply_sender) = request.into_parts();
    let Some(correlation) = headers.get(CORRELATION_ID) else {
        return support::ignore_late_reply(reply_sender.fail(400, "missing correlation-id"));
    };

    // 在等待期间，调用方取消请求或部署停止都能提前退出。
    let context = ContextHandle::try_current()?;
    tokio::select! {
        _ = reply_sender.closed() => return Ok(()),
        _ = context.wait_for_stop_signal() => return Ok(()),
        _ = tokio::time::sleep(REPLY_DELAY) => {}
    }

    let response = body.to_uppercase();
    let options = DeliveryOptions::new().with_header(CORRELATION_ID, correlation);
    support::ignore_late_reply(reply_sender.send_with_options(response, options))
}

async fn run(vertx: &Vertx) -> Result<()> {
    vertx
        .deployer()
        .start(async |ctx| {
            ctx.vertx()
                .event_bus()
                .on_request(&TRANSFORM, handle_transform)?;
            Ok(())
        })
        .await?;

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
    let _log_guard = support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    support::run_and_close(&vertx, run).await
}
