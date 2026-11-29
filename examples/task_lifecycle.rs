//! 丢弃任务句柄会分离等待者。abort 可以单独取消一个消费任务。
//! cargo run --example task_lifecycle
mod support;

use std::cell::Cell;
use std::rc::Rc;
use tokio::sync::oneshot;
use vertx_rs::{Deployment, RequestAddress, Result, TaskHandle, Verticle, Vertx, VertxError};

const COUNT: RequestAddress<(), u32> = RequestAddress::new("count");

struct Counter {
    count: Rc<Cell<u32>>,
    ready: Option<oneshot::Sender<TaskHandle<()>>>,
}

impl Verticle for Counter {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let mut inbox = vertx.event_bus().request_consumer(&COUNT)?;
        let count = Rc::clone(&self.count);
        let owner_thread = std::thread::current().id();
        let task = vertx.spawn_local(async move {
            while let Some(request) = inbox.recv().await? {
                assert_eq!(std::thread::current().id(), owner_thread);
                count.set(count.get() + 1);
                support::ignore_late_reply(request.reply(count.get()))?;
            }
            Ok(())
        })?;
        let sent = self.ready.take().expect("start is called once").send(task);
        sent.map_err(|_| VertxError::Other("caller dropped the task receiver".into()))
    }

    async fn stop(&mut self, _vertx: &Vertx) -> Result<()> {
        println!("counter stopped at {}", self.count.get());
        Ok(())
    }
}

async fn detach_task(deployment: &Deployment) -> Result<()> {
    let (release, gate) = oneshot::channel();
    let (done, finished) = oneshot::channel();
    let task = deployment.spawn(async move {
        gate.await.expect("caller releases the task");
        done.send(()).expect("caller waits for completion");
        Ok(())
    })?;
    drop(task);
    release.send(()).expect("detached task still owns the gate");
    finished.await.expect("detached task completed");
    println!("detached task still completed");
    Ok(())
}

async fn run(vertx: &Vertx) -> Result<()> {
    let (ready, started) = oneshot::channel();
    let group = vertx
        .deploy(|| Counter {
            count: Rc::new(Cell::new(0)),
            ready: Some(ready),
        })
        .await?;
    let deployment = group.single_member().expect("deploy starts one member");
    let consumer_task = started.await.expect("start returned a task handle");
    detach_task(deployment).await?;

    let bus = vertx.event_bus();
    assert_eq!(bus.request(&COUNT, ()).await?, 1);
    consumer_task.abort();
    assert!(matches!(
        consumer_task.await,
        Err(VertxError::TaskCancelled)
    ));
    assert!(matches!(
        bus.request(&COUNT, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    // 消费循环已析构并注销订阅。部署仍接收任务。
    deployment.spawn(async { Ok(()) })?.await?;
    println!("consumer cancelled; deployment still accepts work");
    group.stop().await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    let outcome = support::bounded(run(&vertx)).await;
    support::finish(&vertx, outcome).await
}
