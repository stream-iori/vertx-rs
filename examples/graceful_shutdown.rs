//! 受管任务通知应用关闭，外部限时等待，然后放行 Worker 清理并确认关闭。
//! cargo run --example graceful_shutdown
mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;
use support::batch::Batch;
use tokio::sync::oneshot;
use vertx_rs::{
    CloseStage, ExecutionInfo, ExecutorThread, RequestAddress, Result, ShutdownOptions, TaskHandle,
    Verticle, Vertx, VertxRuntime,
};

const CALLER_WAIT: Duration = Duration::from_millis(250);

const STOP_TASK: RequestAddress<(), TaskHandle<()>> = RequestAddress::new("shutdown.stop_task");
const TASK_STARTED: RequestAddress<(), Vec<()>> = RequestAddress::new("shutdown.task_started");

struct BlockingCleanup {
    started: oneshot::Sender<()>,
    resume: mpsc::Receiver<()>,
}

impl BlockingCleanup {
    fn run(self) -> Result<u32> {
        let execution = ExecutionInfo::current().expect("managed blocking cleanup");
        assert_eq!(execution.thread, ExecutorThread::Worker);
        self.started
            .send(())
            .map_err(|_| support::channel_closed("cleanup startup"))?;
        // 调用方超时或返回错误时，发送端 Drop 也会解除等待。
        self.resume
            .recv()
            .map_err(|_| support::channel_closed("cleanup resume"))?;
        Ok(42)
    }
}

struct Service {
    cleanup: Option<BlockingCleanup>,
    stop_count: Arc<AtomicUsize>,
}

impl Verticle for Service {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let started = Arc::new(Batch::new(1));
        let observed = started.clone();
        let bus = vertx.event_bus();
        bus.request_consumer(&TASK_STARTED)?
            .handler(move |request| observed.collect(request.into_parts().2))?;

        let stopping = vertx.stopping();
        let task = vertx.spawn_local(async move {
            started.record(())?;
            stopping.await;
            Ok(())
        })?;
        let mut task = Some(task);
        bus.request_consumer(&STOP_TASK)?
            .handler(move |request| match task.take() {
                Some(task) => support::ignore_late_reply(request.reply(task)),
                None => support::ignore_late_reply(request.fail(409, "task already claimed")),
            })?;
        Ok(())
    }

    async fn stop(&mut self, vertx: &Vertx) -> Result<()> {
        self.stop_count.fetch_add(1, Ordering::SeqCst);
        let cleanup = self.cleanup.take().expect("stop called once");
        // let work = vertx.execute_blocking(move || cleanup.run());
        // let cleanup_result = work.await;
        // let value = cleanup_result?;
        let value = vertx.execute_blocking(move || cleanup.run()).await?;
        assert_eq!(value, 42);
        Ok(())
    }
}

async fn run(runtime: &VertxRuntime) -> Result<()> {
    let vertx = runtime.vertx();
    let (notify_cleanup_start, cleanup_started) = oneshot::channel();
    let (resume_cleanup, wait_for_resume) = mpsc::channel();
    let stop_count = Arc::new(AtomicUsize::new(0));

    let service = Service {
        cleanup: Some(BlockingCleanup {
            started: notify_cleanup_start,
            resume: wait_for_resume,
        }),
        stop_count: stop_count.clone(),
    };
    // let deployment = vertx.deploy(service);
    // let deployment_result = deployment.await;
    // deployment_result?;
    vertx.deploy(service).await?;

    let bus = vertx.event_bus();
    let task = bus.request(&STOP_TASK, ()).await?;
    bus.request(&TASK_STARTED, ()).await?;

    let instance_stopping = vertx.stopping();
    // 业务只发送信号，应用决定何时关闭实例。
    let (request, requested) = oneshot::channel();
    vertx.run_on_context(move |_| {
        let _ = request.send(());
    });
    requested
        .await
        .map_err(|_| support::channel_closed("shutdown request"))?;
    drop(runtime.close());

    instance_stopping.await;
    task.await?;

    // 关闭已经开始，用独立信号确认 Worker 进入清理，再限制等待关闭的时间。
    // let cleanup_start_result = cleanup_started.await;
    // cleanup_start_result.map_err(|_| support::channel_closed("cleanup startup"))?;
    cleanup_started
        .await
        .map_err(|_| support::channel_closed("cleanup startup"))?;

    // let closing = runtime.closed();
    // let limited_wait = tokio::time::timeout(CALLER_WAIT, closing);
    // let wait_result = limited_wait.await;
    // assert!(wait_result.is_err());
    assert!(
        tokio::time::timeout(CALLER_WAIT, runtime.closed())
            .await
            .is_err()
    );
    assert!(vertx.is_admission_closed());
    println!("close timed out; cooperative task exited; blocking cleanup is still running");

    resume_cleanup
        .send(())
        .map_err(|_| support::channel_closed("cleanup resume"))?;
    // let closing = runtime.closed();
    // let close_result = closing.await;
    // close_result?;
    runtime.closed().await?;
    assert_eq!(stop_count.load(Ordering::SeqCst), 1);
    assert_eq!(
        runtime.vertx().diagnostics().close_stage,
        CloseStage::Closed
    );
    println!("cleanup ran once and closed confirmed all executor threads exited");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .shutdown_options(ShutdownOptions {
            task_drain_grace: Duration::from_millis(125),
        })
        .build()?;
    support::run_and_close(&runtime, run(&runtime)).await
}
