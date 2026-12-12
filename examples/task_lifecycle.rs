//! 丢弃任务句柄会分离等待者。unregister 可以单独注销一个订阅。
//! cargo run --example task_lifecycle

mod support;

use vertx_rs::{
    LocalContext, Result, Verticle, Vertx, VertxError, VertxRuntime, eventbus::RequestAddress,
};

const COUNT: RequestAddress<(), u32> = RequestAddress::new("count");
const HEALTH: RequestAddress<(), &'static str> = RequestAddress::new("counter.health");
const DETACH_TASK: RequestAddress<(), ()> = RequestAddress::new("counter.detach_task");
const UNREGISTER_COUNT: RequestAddress<(), ()> = RequestAddress::new("counter.unregister_count");

struct Counter;

impl Verticle for Counter {
    async fn start(&mut self, ctx: &LocalContext) -> Result<()> {
        let scope = ctx.scope();
        ctx.request_consumer(&DETACH_TASK)?
            .handler(move |request| {
                let (_, _, reply) = request.into_parts();
                let task = scope.spawn(async move {
                    if let Err(error) = support::ignore_late_reply(reply.reply(())) {
                        tracing::error!(%error, "分离任务回复失败");
                    }
                })?;
                // 子任务和这个同步 handler 在同一条 EventLoop 上，等 handler 返回后才能执行。
                drop(task);
                Ok(())
            })?;

        ctx.respond(&HEALTH, |_| async { "ready" })?;

        let mut count = 0;
        let subscription = ctx.request_consumer(&COUNT)?.handler(move |request| {
            count += 1;
            support::ignore_late_reply(request.reply(count))
        })?;

        ctx.request_consumer(&UNREGISTER_COUNT)?
            .handler(move |request| {
                let cleanup = subscription.unregister();
                async move {
                    cleanup.await?;
                    support::ignore_late_reply(request.reply(()))
                }
            })?;
        Ok(())
    }
}

async fn run(vx: &Vertx) -> Result<()> {
    let deployment = vx.deploy(Counter).await?;
    let bus = vx.event_bus();

    bus.request(&DETACH_TASK, ()).await?;
    println!("丢弃句柄后，任务仍然完成了回复");

    assert_eq!(bus.request(&COUNT, ()).await?, 1);
    assert_eq!(bus.request(&COUNT, ()).await?, 2);

    bus.request(&UNREGISTER_COUNT, ()).await?;
    assert!(matches!(
        bus.request(&COUNT, ()).await,
        Err(VertxError::NoConsumer(address)) if address == COUNT.address()
    ));

    assert_eq!(bus.request(&HEALTH, ()).await?, "ready");
    println!("计数订阅已注销，健康检查仍返回 ready");

    deployment.stop().await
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
