//! 业务任务通知应用关闭。等待超时后，应用仍然可以继续等待清理完成。
//! cargo run --example graceful_shutdown

mod support;

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::Duration,
};
use tokio::sync::oneshot;
use vertx_rs::{
    EventLoopContext, Result, StopContext, Verticle, VertxError, VertxRuntime,
    diagnostics::{CloseStage, ExecutionInfo, ExecutorThread},
};

struct Service {
    request: Option<oneshot::Sender<()>>,
    exited: Option<oneshot::Sender<()>>,
    cleanup: Option<BlockingCleanup>,
    stop_count: Arc<AtomicUsize>,
}

impl Verticle for Service {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let request = self.request.take().expect("只启动一次");
        let exited = self.exited.take().expect("只启动一次");
        let stopping = ctx.wait_for_stop_signal();
        ctx.spawn(async move {
            // 业务只能发信号，由持有 runtime 的应用发起关闭。
            let _ = request.send(());
            stopping.await;
            let _ = exited.send(());
        })?;
        Ok(())
    }

    async fn stop(&mut self, ctx: &StopContext) -> Result<()> {
        self.stop_count.fetch_add(1, Ordering::SeqCst);
        let cleanup = self.cleanup.take().expect("只停止一次");
        let value = ctx.spawn_blocking(move || cleanup.run())?.await??;
        assert_eq!(value, 42);
        Ok(())
    }
}

struct BlockingCleanup {
    started: oneshot::Sender<()>,
    resume: mpsc::Receiver<()>,
}

impl BlockingCleanup {
    fn run(self) -> Result<u32> {
        let info = ExecutionInfo::current().expect("在清理任务内");
        assert_eq!(info.executor_thread, ExecutorThread::Worker);
        self.started
            .send(())
            .map_err(|_| support::channel_closed("cleanup startup"))?;
        // 用可控的等待模拟慢清理。应用提前退出时，丢弃发送端也会解除等待。
        self.resume
            .recv()
            .map_err(|_| support::channel_closed("cleanup resume"))?;
        Ok(42)
    }
}

async fn run(runtime: &VertxRuntime) -> Result<Arc<AtomicUsize>> {
    let vertx = runtime.vertx();
    let (request, requested) = oneshot::channel();
    let (exited, task_done) = oneshot::channel();
    let (started, cleaning) = oneshot::channel();
    let (release, resume) = mpsc::channel();
    let stop_count = Arc::new(AtomicUsize::new(0));

    vertx
        .deploy(Service {
            request: Some(request),
            exited: Some(exited),
            cleanup: Some(BlockingCleanup { started, resume }),
            stop_count: stop_count.clone(),
        })
        .await?;

    requested
        .await
        .map_err(|_| support::channel_closed("shutdown request"))?;
    runtime.begin_close()?;
    vertx.wait_for_stop_signal().await;
    task_done
        .await
        .map_err(|_| support::channel_closed("task exit"))?;
    cleaning
        .await
        .map_err(|_| support::channel_closed("cleanup startup"))?;

    // 只限制这一次等待。清理仍在 Worker 上运行。
    let wait = tokio::time::timeout(Duration::from_millis(50), runtime.wait_closed()).await;
    assert!(wait.is_err());
    assert!(vertx.is_work_admission_closed());
    println!("等待超时，业务任务已退出，Worker 仍在清理");

    release
        .send(())
        .map_err(|_| support::channel_closed("cleanup resume"))?;
    Ok(stop_count)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let runtime = VertxRuntime::try_new()?;
    let limit = Duration::from_secs(5);
    let outcome = tokio::time::timeout(limit, run(&runtime))
        .await
        .unwrap_or_else(|_| {
            Err(VertxError::Other(format!(
                "example timed out after {limit:?}"
            )))
        });
    let stop_count = match outcome {
        Ok(count) => count,
        // 业务失败时也要发起关闭，保留原始错误和可能的清理错误。
        Err(cause) => {
            return match runtime.close().await {
                Ok(()) => Err(cause),
                Err(cleanup) => Err(VertxError::LifecycleFailed {
                    cause: Box::new(cause),
                    cleanup: vec![cleanup],
                }),
            };
        }
    };
    runtime.wait_closed().await?;
    assert_eq!(stop_count.load(Ordering::SeqCst), 1);
    assert_eq!(
        runtime.vertx().diagnostics_snapshot().close_stage,
        CloseStage::Closed
    );
    println!("清理执行一次，全部执行器线程已退出");
    Ok(())
}
