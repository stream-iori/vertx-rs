//! 实例任务请求关闭，外部等待共享 Worker 池完成 blocking 清理。
//! cargo run --example graceful_shutdown
//! 首次 ShutdownTimeout 是预期结果；不用 sleep 猜测清理进度。
mod support;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{
    CloseStage, ExecutionInfo, ExecutorThread, Result, ShutdownOptions, Verticle, Vertx, VertxError,
};

struct Service {
    task_started: Option<oneshot::Sender<()>>,
    cancelled: Option<oneshot::Sender<()>>,
    blocking_started: Option<oneshot::Sender<()>>,
    release: Option<std::sync::mpsc::Receiver<()>>,
    cleaned: Option<oneshot::Sender<()>>,
    stop_count: Arc<AtomicUsize>,
}
impl Verticle for Service {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let cancelled = self.cancelled.take().expect("start called once");
        let task_started = self.task_started.take().expect("start called once");
        let stopping = vertx.stopping();
        vertx.spawn_local(async move {
            task_started.send(()).map_err(|_| VertxError::ReplyClosed)?;
            stopping.await;
            cancelled.send(()).map_err(|_| VertxError::ReplyClosed)?;
            Ok(())
        })?;
        Ok(())
    }
    async fn stop(&mut self, vertx: &Vertx) -> Result<()> {
        self.stop_count.fetch_add(1, Ordering::SeqCst);
        let release = self.release.take().expect("stop called once");
        let started = self.blocking_started.take().expect("stop called once");
        let value = vertx
            .execute_blocking(move || {
                assert!(matches!(
                    ExecutionInfo::current().map(|info| info.thread),
                    Some(ExecutorThread::Worker)
                ));
                started.send(()).map_err(|_| VertxError::ReplyClosed)?;
                // 若外层业务超时或失败，发送端 Drop 也会解除这个等待。
                release
                    .recv()
                    .map_err(|_| VertxError::Other("cleanup gate closed".into()))?;
                Ok(42)
            })
            .await?;
        assert_eq!(value, 42);
        self.cleaned
            .take()
            .expect("stop called once")
            .send(())
            .map_err(|_| VertxError::ReplyClosed)?;
        Ok(())
    }
}
async fn run(vx: &Vertx) -> Result<()> {
    let (task_started, task_ready) = oneshot::channel();
    let (cancelled, saw_cancel) = oneshot::channel();
    let (blocking_started, started) = oneshot::channel();
    let (release, gate) = std::sync::mpsc::channel();
    let (cleaned, finished) = oneshot::channel();
    let count = Arc::new(AtomicUsize::new(0));
    let stops = count.clone();
    vx.deploy(move || Service {
        task_started: Some(task_started),
        cancelled: Some(cancelled),
        blocking_started: Some(blocking_started),
        release: Some(gate),
        cleaned: Some(cleaned),
        stop_count: stops,
    })
    .await?;
    task_ready.await.map_err(|_| VertxError::ReplyClosed)?;
    let instance_stopping = vx.stopping();
    let (instance_started, instance_ready) = oneshot::channel();
    let instance_task = vx.run_on_context(move |_| async move {
        instance_started
            .send(())
            .map_err(|_| VertxError::ReplyClosed)?;
        instance_stopping.await;
        println!("instance task observed shutdown");
        Ok(())
    })?;
    instance_ready.await.map_err(|_| VertxError::ReplyClosed)?;

    vx.run_on_context(|vertx| async move { vertx.request_close() })?
        .await?;
    println!("instance task requested shutdown");
    let first = vx.close().await;
    assert!(matches!(first, Err(VertxError::ShutdownTimeout(_))));
    instance_task.await?;
    saw_cancel.await.map_err(|_| VertxError::ReplyClosed)?;
    started.await.map_err(|_| VertxError::ReplyClosed)?;
    assert!(vx.is_admission_closed());
    assert!(matches!(
        vx.run_on_context(|_| async { Ok(()) }),
        Err(VertxError::VertxClosed)
    ));
    println!("close timed out; cooperative task exited; blocking cleanup is still running");
    release.send(()).map_err(|_| VertxError::ReplyClosed)?;
    finished.await.map_err(|_| VertxError::ReplyClosed)?;
    vx.wait_closed().await?;
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let snapshot = vx.diagnostics();
    assert_eq!(snapshot.close_stage, CloseStage::Closed);
    assert_eq!(snapshot.active_tasks, 0);
    assert_eq!(snapshot.active_deployments, 0);
    assert_eq!(snapshot.active_consumers, 0);
    assert_eq!(snapshot.blocking_waiting + snapshot.blocking_running, 0);
    println!("cleanup ran once and wait_closed confirmed all executor threads exited");
    Ok(())
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .shutdown_options(ShutdownOptions {
            wait_timeout: Duration::from_millis(250),
            task_drain_grace: Duration::from_millis(125),
        })
        .build()?;
    let outcome = support::bounded(run(&vx)).await;
    support::finish(&vx, outcome).await
}
