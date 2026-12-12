//! 受管任务通知应用关闭，外部限时等待，然后放行 Worker 清理并确认关闭。
//! cargo run --example graceful_shutdown
mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;
use support::batch::Batch;
use tokio::sync::oneshot;
use vertx_rs::{
    Result, Verticle, VertxRuntime, diagnostics::CloseStage, diagnostics::ExecutionInfo,
    diagnostics::ExecutorThread, eventbus::RequestAddress, runtime::ShutdownOptions,
    task::JoinHandle,
};

const CALLER_WAIT: Duration = Duration::from_millis(250);

const STOP_TASK: RequestAddress<(), JoinHandle<Result<()>>> =
    RequestAddress::new("shutdown.stop_task");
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
    async fn start(&mut self, vertx: &vertx_rs::LocalContext) -> Result<()> {
        let started = Arc::new(Batch::new(1));
        let observed = started.clone();

        vertx
            .request_consumer(&TASK_STARTED)?
            .handler(move |request| observed.collect(request.into_parts().2))?;

        let stopping = vertx.stopping();
        let task = vertx.spawn(async move {
            started.record(())?;
            stopping.await;
            Ok(())
        })?;
        let mut task = Some(task);
        vertx
            .request_consumer(&STOP_TASK)?
            .handler(move |request| match task.take() {
                Some(task) => support::ignore_late_reply(request.reply(task)),
                None => support::ignore_late_reply(request.fail(409, "task already claimed")),
            })?;
        Ok(())
    }

    async fn stop(&mut self, vertx: &vertx_rs::StopContext) -> Result<()> {
        self.stop_count.fetch_add(1, Ordering::SeqCst);
        let cleanup = self.cleanup.take().expect("stop called once");

        let value = vertx.spawn_blocking(move || cleanup.run())?.await??;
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

    vertx.deploy(service).await?;

    let bus = vertx.event_bus();
    let task = bus.request(&STOP_TASK, ()).await?;
    bus.request(&TASK_STARTED, ()).await?;

    let instance_stopping = vertx.stopping();
    // 业务只发送信号，应用决定何时关闭实例。
    let (request, requested) = oneshot::channel();
    vertx.spawn(async move {
        let _ = request.send(());
    })?;
    requested
        .await
        .map_err(|_| support::channel_closed("shutdown request"))?;
    runtime.request_close()?;

    instance_stopping.await;
    task.await??;

    // 关闭已经开始，用独立信号确认 Worker 进入清理，再限制等待关闭的时间。

    cleanup_started
        .await
        .map_err(|_| support::channel_closed("cleanup startup"))?;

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
    let _log_guard = support::init_tracing();
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .shutdown_options(ShutdownOptions {
            task_drain_grace: Duration::from_millis(125),
        })
        .build()?;
    let limit = Duration::from_secs(5);
    let outcome = tokio::time::timeout(limit, run(&runtime))
        .await
        .unwrap_or(Err(vertx_rs::VertxError::Timeout(limit)));
    let closed = runtime.close().await;
    outcome.and(closed)
}
