//! 回调拆出 TypedReplyHandle，计算完成后附带响应 headers 回复。
//! cargo run --example deferred_reply
//! 订阅最多同时处理两条请求。
mod support;
use vertx_rs::{
    ConsumerOptions, DeliveryOptions, RequestAddress, RequestOptions, Result, Verticle, Vertx,
    VertxError,
};

const TRANSFORM: RequestAddress<String, String> = RequestAddress::new("transform");

fn transform(body: &str) -> String {
    let hash = body.bytes().cycle().take(100_000).fold(0u64, |hash, byte| {
        hash.rotate_left(5).wrapping_add(u64::from(byte))
    });
    format!("{}:{hash:016x}", body.to_uppercase())
}
struct Transformer;
impl Verticle for Transformer {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let instance = vertx.clone();
        vertx
            .event_bus()
            .consumer_with(&TRANSFORM, ConsumerOptions::new().with_concurrency(2))?
            .handler(move |request| {
                let blocking = instance.clone();
                async move {
                    let (body, headers, reply) = request.into_parts();
                    let Some(correlation) = headers.get("correlation-id") else {
                        return support::ignore_late_reply(
                            reply.fail(400, "missing correlation-id"),
                        );
                    };
                    let response = blocking
                        .execute_blocking_with(move || Ok(transform(&body)), false)
                        .await?;
                    support::ignore_late_reply(reply.reply_with(
                        response,
                        DeliveryOptions::new().header("correlation-id", correlation),
                    ))
                }
            })?;
        Ok(())
    }
}
async fn run(vx: &Vertx) -> Result<()> {
    vx.deploy(|| Transformer).await?;
    let bus = vx.event_bus();
    let requests = ["alpha", "beta", "gamma"]
        .into_iter()
        .enumerate()
        .map(|(id, word)| {
            let bus = &bus;
            async move {
                let correlation = format!("job-{id}");
                let response = bus
                    .request_message_with(
                        &TRANSFORM,
                        word.to_owned(),
                        RequestOptions::new().header("correlation-id", correlation.clone()),
                    )
                    .await?;
                assert_eq!(response.body(), &transform(word));
                assert_eq!(
                    response.headers().get("correlation-id"),
                    Some(correlation.as_str())
                );
                println!("{correlation}: {}", response.body());
                Ok::<_, VertxError>(())
            }
        });
    futures::future::try_join_all(requests).await?;
    Ok(())
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()?;
    let outcome = support::bounded(run(&vx)).await;
    support::finish(&vx, outcome).await
}
