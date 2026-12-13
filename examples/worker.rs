//! 对比普通任务和 Worker 服务的执行位置。
//! cargo run --example worker

use vertx_rs::{
    Result, VertxRuntime, WorkerContext,
    diagnostics::{ExecutionInfo, ExecutorThread},
    eventbus::RequestAddress,
};

const WHERE: RequestAddress<(), ExecutorThread> = RequestAddress::new("worker.where");

fn here() -> ExecutionInfo {
    ExecutionInfo::current().expect("在受管任务内")
}

async fn start_worker(ctx: WorkerContext) -> Result<()> {
    // Worker 普通任务需要 Send。等待后仍属于这个 Context，可能换一条 Worker 线程。
    let id = ctx.id();
    ctx.vertx()
        .event_bus()
        .respond(&WHERE, move |_| async move {
            tokio::task::yield_now().await;
            let info = here();
            assert_eq!(info.context_id, id);
            info.executor_thread
        })?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::try_new()?;
    runtime
        .run(async |vertx| {
            vertx.deploy_worker_with_start(start_worker).await?;
            let ordinary = vertx.spawn(async { here().executor_thread })?.await?;
            let worker = vertx.event_bus().request(&WHERE, ()).await?;
            println!("普通任务 {ordinary:?}\nWorker 服务 {worker:?}");
            assert!(matches!(ordinary, ExecutorThread::EventLoop(_)));
            assert_eq!(worker, ExecutorThread::Worker);
            Ok(())
        })
        .await
}
