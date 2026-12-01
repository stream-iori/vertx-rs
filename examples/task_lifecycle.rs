//! 丢弃任务句柄会分离等待者。unregister 可以单独注销一个订阅。
//! cargo run --example task_lifecycle
mod support;

use tokio::sync::oneshot;
use vertx_rs::{Deployment, RequestAddress, Result, Subscription, Verticle, Vertx, VertxError};

const COUNT: RequestAddress<(), u32> = RequestAddress::new("count");

struct Counter {
    subscription_ready: Option<oneshot::Sender<Subscription>>,
}

impl Verticle for Counter {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let mut count = 0;
        let subscription = vertx
            .event_bus()
            .consumer(&COUNT)?
            .handler(move |request| {
                count += 1;
                async move { support::ignore_late_reply(request.reply(count)) }
            })?;
        self.subscription_ready
            .take()
            .expect("start is called once")
            .send(subscription)
            .map_err(|_| support::channel_closed("subscription startup"))
    }
}

async fn demonstrate_detached_task(deployment: &Deployment) -> Result<()> {
    let (release, wait_for_release) = oneshot::channel();
    let (notify_completion, finished) = oneshot::channel();
    let task = deployment.spawn(async move {
        wait_for_release
            .await
            .map_err(|_| support::channel_closed("task release"))?;
        notify_completion
            .send(())
            .map_err(|_| support::channel_closed("task completion"))
    })?;
    drop(task);
    release
        .send(())
        .map_err(|_| support::channel_closed("task release"))?;
    finished
        .await
        .map_err(|_| support::channel_closed("task completion"))?;
    println!("detached task still completed");
    Ok(())
}

async fn run(vertx: &Vertx) -> Result<()> {
    let (subscription_ready, started) = oneshot::channel();
    let group = vertx
        .deploy(|| Counter {
            subscription_ready: Some(subscription_ready),
        })
        .await?;
    let deployment = group.single_member().expect("deploy starts one member");
    let subscription = started
        .await
        .map_err(|_| support::channel_closed("subscription startup"))?;
    demonstrate_detached_task(deployment).await?;

    let bus = vertx.event_bus();
    assert_eq!(bus.request(&COUNT, ()).await?, 1);
    assert_eq!(bus.request(&COUNT, ()).await?, 2);
    subscription.unregister().await?;
    assert!(matches!(
        bus.request(&COUNT, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    // 消费循环已析构并注销订阅。部署仍接收任务。
    deployment.spawn(async { Ok(()) })?.await?;
    println!("subscription removed; deployment still accepts work");
    group.stop().await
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
