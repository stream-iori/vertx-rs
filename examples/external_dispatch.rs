//! 从 Vert.x 外部的 OS 线程提交实例任务和定向部署任务。
//! cargo run --example external_dispatch
mod support;

use std::sync::mpsc;
use std::thread::{ThreadId, current};
use tokio::sync::oneshot;
use vertx_rs::{
    ContextId, Deployment, ExecutionInfo, Result, TaskHandle, ThreadOperation, Verticle, Vertx,
    VertxError,
};

struct Service {
    started: Option<oneshot::Sender<(ExecutionInfo, ThreadId)>>,
}

impl Verticle for Service {
    async fn start(&mut self, _vertx: &Vertx) -> Result<()> {
        let execution = ExecutionInfo::current().expect("managed start");
        self.started
            .take()
            .expect("start called once")
            .send((execution, current().id()))
            .map_err(|_| support::channel_closed("service startup"))
    }
}

fn submit_tasks(
    vertx: Vertx,
    deployment: Deployment,
    execution: ExecutionInfo,
    owner_thread: ThreadId,
) -> Result<(TaskHandle<ContextId>, TaskHandle<ContextId>)> {
    assert!(ExecutionInfo::current().is_none());

    let instance_task = vertx.run_on_context(|vertx| async move {
        assert!(vertx.current_deployment().is_none());
        Ok(ExecutionInfo::current().expect("managed task").context_id)
    })?;
    let deployment_task = deployment.spawn(async move {
        assert_eq!(ExecutionInfo::current(), Some(execution));
        assert_eq!(current().id(), owner_thread);
        Ok(execution.context_id)
    })?;

    Ok((instance_task, deployment_task))
}

async fn sample_blocking_work(vertx: &Vertx) -> Result<()> {
    let (notify_start, started) = oneshot::channel();
    let (resume, wait_for_resume) = mpsc::channel();
    let task = vertx.run_on_context(move |vertx| async move {
        vertx
            .execute_blocking(move || {
                let execution = ExecutionInfo::current().expect("managed blocking work");
                notify_start
                    .send(execution.context_id)
                    .map_err(|_| support::channel_closed("blocking startup"))?;
                wait_for_resume
                    .recv()
                    .map_err(|_| support::channel_closed("blocking resume"))
            })
            .await
    })?;

    let context_id = started
        .await
        .map_err(|_| support::channel_closed("blocking startup"))?;
    let snapshot = vertx.diagnostics();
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
    resume
        .send(())
        .map_err(|_| support::channel_closed("blocking resume"))?;
    task.await
}

async fn run(vertx: &Vertx) -> Result<()> {
    let (notify_start, started) = oneshot::channel();
    let group = vertx
        .deploy(|| Service {
            started: Some(notify_start),
        })
        .await?;
    let deployment = group.single_member().expect("deploy starts one member");
    let (execution, owner_thread) = started
        .await
        .map_err(|_| support::channel_closed("service startup"))?;

    // 调用方的 Tokio blocking 线程在 Vert.x 之外，只负责提交。
    let instance = vertx.clone();
    let target = deployment.clone();
    let submission = tokio::task::spawn_blocking(move || {
        submit_tasks(instance, target, execution, owner_thread)
    });
    let (instance_task, deployment_task) = submission.await??;
    let (instance_id, deployment_id) = tokio::try_join!(instance_task, deployment_task)?;
    assert_ne!(instance_id, deployment_id);
    println!("instance context {instance_id}, deployment context {deployment_id}");

    group.stop().await?;
    assert!(matches!(
        deployment.spawn(async { Ok(()) }),
        Err(VertxError::DeploymentTerminated(_))
    ));
    sample_blocking_work(vertx).await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()?;
    support::run_and_close(&vertx, run(&vertx)).await
}
