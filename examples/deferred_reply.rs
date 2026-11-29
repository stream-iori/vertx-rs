//! 消费循环拆出 TypedReplyHandle 交给受管任务，稍后附带响应 headers 回复。
//! cargo run --example deferred_reply
//! 消费循环最多派发两条在途任务。
mod support;
use std::sync::Arc;
use tokio::sync::Semaphore;
use vertx_rs::{
    DeliveryOptions, RequestAddress, RequestOptions, Result, Verticle, Vertx, VertxError,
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
        let mut inbox = vertx.event_bus().request_consumer(&TRANSFORM)?;
        let instance = vertx.clone();
        let slots = Arc::new(Semaphore::new(2));
        let stopping = vertx.stopping();
        vertx.spawn_local(async move {
            tokio::pin!(stopping);
            loop {
                // 先留出处理名额。名额用完时，后续请求继续留在邮箱里。
                let permit = tokio::select! {
                    biased;
                    _ = &mut stopping => return Ok(()),
                    permit = slots.clone().acquire_owned() => permit.expect("semaphore stays open"),
                };
                let Some(env) = inbox.recv().await? else {
                    return Ok(());
                };
                let processing = env.processing();
                let (body, headers, reply) = env.into_parts();
                let blocking = instance.clone();
                instance.spawn_local(processing.run(async move {
                    let Some(correlation) = headers.get("correlation-id") else {
                        return support::ignore_late_reply(
                            reply.fail(400, "missing correlation-id"),
                        );
                    };
                    // 计算持有名额，等待者取消时也要等计算真正结束才释放。
                    let (response, _permit) = blocking
                        .execute_blocking_unordered(move || Ok((transform(&body), permit)))
                        .await?;
                    support::ignore_late_reply(reply.reply_with(
                        response,
                        DeliveryOptions::new().header("correlation-id", correlation),
                    ))
                }))?;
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
