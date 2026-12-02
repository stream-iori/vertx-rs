//! 丢弃任务句柄会分离等待者。unregister 可以单独注销一个订阅。
//! cargo run --example task_lifecycle
mod support;

use tokio::sync::oneshot;
use vertx_rs::{RequestAddress, Result, Subscription, Verticle, Vertx, VertxError};

const COUNT: RequestAddress<(), u32> = RequestAddress::new("count");
const HEALTH: RequestAddress<(), &'static str> = RequestAddress::new("counter.health");

struct Counter {
    subscription_ready: Option<oneshot::Sender<Subscription>>,
}

impl Verticle for Counter {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        // let demonstration = demonstrate_detached_task(vertx);
        // let demonstration_result = demonstration.await;
        // demonstration_result?;
        demonstrate_detached_task(vertx).await?;

        let bus = vertx.event_bus();
        let health = bus.consumer(&HEALTH)?;
        health.handler(|request| support::ignore_late_reply(request.reply("ready")))?;

        let mut count = 0;
        let counter = bus.consumer(&COUNT)?;
        let subscription = counter.handler(move |request| {
            count += 1;
            support::ignore_late_reply(request.reply(count))
        })?;
        self.subscription_ready
            .take()
            .expect("start is called once")
            .send(subscription)
            .map_err(|_| support::channel_closed("subscription startup"))
    }
}

async fn demonstrate_detached_task(vertx: &Vertx) -> Result<()> {
    let (release, wait_for_release) = oneshot::channel();
    let (notify_completion, finished) = oneshot::channel();
    let task = vertx.spawn_local(async move {
        // let release_result = wait_for_release.await;
        // release_result.map_err(|_| support::channel_closed("task release"))?;
        wait_for_release
            .await
            .map_err(|_| support::channel_closed("task release"))?;
        notify_completion
            .send(())
            .map_err(|_| support::channel_closed("task completion"))
    })?;
    // 先丢掉句柄，再放行任务，用 finished 确认任务仍能跑完。
    drop(task);
    release
        .send(())
        .map_err(|_| support::channel_closed("task release"))?;
    // let completion_result = finished.await;
    // completion_result.map_err(|_| support::channel_closed("task completion"))?;
    finished
        .await
        .map_err(|_| support::channel_closed("task completion"))?;
    println!("detached task still completed");
    Ok(())
}

async fn run(vertx: &Vertx) -> Result<()> {
    let (subscription_ready, started) = oneshot::channel();
    let create_counter = || Counter {
        subscription_ready: Some(subscription_ready),
    };
    // let startup = vertx.deploy(create_counter);
    // let startup_result = startup.await;
    // let group = startup_result?;
    let group = vertx.deploy(create_counter).await?;

    // let subscription_result = started.await;
    // let subscription =
    //     subscription_result.map_err(|_| support::channel_closed("subscription startup"))?;
    let subscription = started
        .await
        .map_err(|_| support::channel_closed("subscription startup"))?;

    let bus = vertx.event_bus();
    // let first_request = bus.request(&COUNT, ());
    // let first_reply_result = first_request.await;
    // let first_count = first_reply_result?;
    // assert_eq!(first_count, 1);
    assert_eq!(bus.request(&COUNT, ()).await?, 1);

    // let second_request = bus.request(&COUNT, ());
    // let second_reply_result = second_request.await;
    // let second_count = second_reply_result?;
    // assert_eq!(second_count, 2);
    assert_eq!(bus.request(&COUNT, ()).await?, 2);

    // let unregistering = subscription.unregister();
    // let unregister_result = unregistering.await;
    // unregister_result?;
    subscription.unregister().await?;

    // let request = bus.request(&COUNT, ());
    // let reply_after_unregister = request.await;
    let reply_after_unregister = bus.request(&COUNT, ()).await;
    assert!(matches!(
        reply_after_unregister,
        Err(VertxError::NoConsumer(_))
    ));

    // let health_request = bus.request(&HEALTH, ());
    // let health_result = health_request.await;
    // let status = health_result?;
    let status = bus.request(&HEALTH, ()).await?;
    assert_eq!(status, "ready");
    println!("count subscription removed; health endpoint still replies");

    // let stopping = group.stop();
    // stopping.await
    group.stop().await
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
