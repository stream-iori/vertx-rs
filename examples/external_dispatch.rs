//! 外部 OS 线程可以派发实例级任务，也可以指定部署。
//! cargo run --example external_dispatch
mod support;
use std::sync::mpsc;
use std::thread::{JoinHandle, ThreadId};
use tokio::sync::oneshot;
use vertx_rs::{
    DispatchTarget, ExecutionInfo, Result, ThreadOperation, Verticle, Vertx, VertxError,
};

struct Service {
    ready: Option<oneshot::Sender<(ExecutionInfo, ThreadId)>>,
}

async fn sample_blocking_work(vx: &Vertx) -> Result<()> {
    let (entered, started) = oneshot::channel();
    let (release, gate) = mpsc::channel();
    let task = vx.run_on_context(move |vertx| async move {
        vertx
            .execute_blocking(move || {
                let execution = ExecutionInfo::current().expect("managed blocking work");
                entered
                    .send(execution.context_id)
                    .map_err(|_| VertxError::ReplyClosed)?;
                gate.recv().map_err(|_| VertxError::ReplyClosed)
            })
            .await
    })?;
    let context_id = started.await.map_err(|_| VertxError::ReplyClosed)?;
    let snapshot = vx.diagnostics();
    let worker = snapshot
        .threads
        .iter()
        .find(|thread| {
            thread.context_id == context_id && thread.operation == ThreadOperation::Blocking
        })
        .ok_or_else(|| VertxError::Other("expected an active blocking operation".into()))?;
    println!(
        "task {} on {:?} currently blocking for {:?}",
        worker.task_id,
        worker.thread_id,
        worker.started_at.elapsed()
    );
    release.send(()).map_err(|_| VertxError::ReplyClosed)?;
    task.await
}
impl Verticle for Service {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let execution = ExecutionInfo::current().expect("managed start");
        let instance_context = vertx
            .run_on_context_with(DispatchTarget::Instance, |vertx| async move {
                assert!(vertx.current_deployment().is_none());
                Ok(ExecutionInfo::current().expect("managed task").context_id)
            })?
            .await?;
        assert_ne!(instance_context, execution.context_id);
        println!("explicit instance context {instance_context}");
        self.ready
            .take()
            .expect("start called once")
            .send((execution, std::thread::current().id()))
            .map_err(|_| VertxError::ReplyClosed)
    }
}
async fn run(vx: &Vertx, external: &mut Option<JoinHandle<()>>) -> Result<()> {
    let (ready, context) = oneshot::channel();
    let group = vx.deploy(|| Service { ready: Some(ready) }).await?;
    let deployment = group.single_member().expect("deploy starts one member");
    let (execution, owner_thread) = context.await.map_err(|_| VertxError::ReplyClosed)?;
    let (submitted, tasks) = oneshot::channel();
    let target = deployment.clone();
    let instance = vx.clone();
    *external = Some(std::thread::spawn(move || {
        assert!(ExecutionInfo::current().is_none());
        let instance_task = instance.run_on_context(|vertx| async move {
            let current = ExecutionInfo::current().expect("managed task");
            assert!(vertx.current_deployment().is_none());
            Ok(current.context_id)
        });
        let deployment_task = target.spawn(async move {
            let current = ExecutionInfo::current().expect("managed task");
            assert_eq!(current, execution);
            assert_eq!(std::thread::current().id(), owner_thread);
            Ok(current.context_id)
        });
        let _ = submitted.send((instance_task, deployment_task));
    }));
    let (instance_task, deployment_task) = tasks.await.map_err(|_| VertxError::ReplyClosed)?;
    let (instance_id, deployment_context_id) = tokio::try_join!(instance_task?, deployment_task?)?;
    assert_ne!(instance_id, deployment_context_id);
    println!("instance context {instance_id}, deployment context {deployment_context_id}");
    group.stop().await?;
    assert!(matches!(
        deployment.spawn(async { Ok(()) }),
        Err(VertxError::DeploymentTerminated(_))
    ));
    sample_blocking_work(vx).await?;
    Ok(())
}
fn main() -> Result<()> {
    support::init_tracing();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| VertxError::Other(format!("caller runtime: {error}")))?;
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()?;
    let mut external = None;
    let outcome = runtime.block_on(async {
        let outcome = support::bounded(run(&vx, &mut external)).await;
        support::finish(&vx, outcome).await
    });
    // 外部线程只提交任务，不等待任务完成；在异步 runtime 外回收它。
    let joined = external.map_or(Ok(()), |thread| {
        thread
            .join()
            .map_err(|_| VertxError::Join("external thread panicked".into()))
    });
    match (outcome, joined) {
        (Ok(()), joined) => joined,
        (Err(cause), Ok(())) => Err(cause),
        (Err(cause), Err(cleanup)) => Err(VertxError::LifecycleFailed {
            cause: Box::new(cause),
            cleanup: vec![cleanup],
        }),
    }
}
