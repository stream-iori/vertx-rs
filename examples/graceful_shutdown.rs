//! 受管任务发起关闭，外部限时等待，然后放行 Worker 清理并确认关闭。
//! cargo run --example graceful_shutdown
mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{
    CloseStage, ExecutionInfo, ExecutorThread, Result, ShutdownOptions, Verticle, Vertx, VertxError,
};

const CALLER_WAIT: Duration = Duration::from_millis(250);

struct StopObserver {
    started: oneshot::Sender<()>,
    stopped: oneshot::Sender<()>,
}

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
    observer: Option<StopObserver>,
    cleanup: Option<BlockingCleanup>,
    stop_count: Arc<AtomicUsize>,
}

impl Verticle for Service {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let observer = self.observer.take().expect("start called once");
        let stopping = vertx.stopping();
        vertx.spawn_local(async move {
            observer
                .started
                .send(())
                .map_err(|_| support::channel_closed("task startup"))?;
            stopping.await;
            observer
                .stopped
                .send(())
                .map_err(|_| support::channel_closed("task stop"))
        })?;
        Ok(())
    }

    async fn stop(&mut self, vertx: &Vertx) -> Result<()> {
        self.stop_count.fetch_add(1, Ordering::SeqCst);
        let cleanup = self.cleanup.take().expect("stop called once");
        let result = vertx.execute_blocking(move || cleanup.run()).await?;
        assert_eq!(result, 42);
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    let (notify_task_start, task_started) = oneshot::channel();
    let (notify_task_stop, task_stopped) = oneshot::channel();
    let (notify_cleanup_start, cleanup_started) = oneshot::channel();
    let (resume_cleanup, wait_for_resume) = mpsc::channel();
    let stop_count = Arc::new(AtomicUsize::new(0));

    let service = Service {
        observer: Some(StopObserver {
            started: notify_task_start,
            stopped: notify_task_stop,
        }),
        cleanup: Some(BlockingCleanup {
            started: notify_cleanup_start,
            resume: wait_for_resume,
        }),
        stop_count: stop_count.clone(),
    };
    vertx.deploy(|| service).await?;
    task_started
        .await
        .map_err(|_| support::channel_closed("task startup"))?;

    let (notify_instance_start, instance_started) = oneshot::channel();
    let instance_stopping = vertx.stopping();
    let instance_task = vertx.run_on_context(move |_| async move {
        notify_instance_start
            .send(())
            .map_err(|_| support::channel_closed("instance task startup"))?;
        instance_stopping.await;
        println!("instance task observed shutdown");
        Ok(())
    })?;
    instance_started
        .await
        .map_err(|_| support::channel_closed("instance task startup"))?;

    // 在实例任务中只发起关闭。等待关闭由外部调用方负责。
    vertx
        .run_on_context(|vertx| async move {
            drop(vertx.close());
            Ok(())
        })?
        .await?;
    println!("instance task requested shutdown");

    instance_task.await?;
    task_stopped
        .await
        .map_err(|_| support::channel_closed("task stop"))?;
    cleanup_started
        .await
        .map_err(|_| support::channel_closed("cleanup startup"))?;
    assert!(
        tokio::time::timeout(CALLER_WAIT, vertx.closed())
            .await
            .is_err()
    );
    assert!(vertx.is_admission_closed());
    assert!(matches!(
        vertx.run_on_context(|_| async { Ok(()) }),
        Err(VertxError::VertxClosed)
    ));
    println!("close timed out; cooperative task exited; blocking cleanup is still running");

    resume_cleanup
        .send(())
        .map_err(|_| support::channel_closed("cleanup resume"))?;
    vertx.closed().await?;
    assert_eq!(stop_count.load(Ordering::SeqCst), 1);
    assert_eq!(vertx.diagnostics().close_stage, CloseStage::Closed);
    println!("cleanup ran once and closed confirmed all executor threads exited");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .shutdown_options(ShutdownOptions {
            task_drain_grace: Duration::from_millis(125),
        })
        .build()?;
    support::run_and_close(&vertx, run(&vertx)).await
}
