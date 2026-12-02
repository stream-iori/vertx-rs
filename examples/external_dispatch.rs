//! 从同一外部线程派发回调，并向指定部署提交任务。
//! cargo run --example external_dispatch
mod support;

use std::sync::mpsc::channel;
use std::thread::{ThreadId, current};
use tokio::sync::{mpsc, oneshot};
use vertx_rs::{
    ContextId, Deployment, ExecutionInfo, Result, ThreadOperation, Verticle, Vertx, VertxError,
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

fn submit_callbacks(vertx: &Vertx, report: mpsc::UnboundedSender<(ContextId, ThreadId)>) {
    let caller = current().id();
    for _ in 0..2 {
        let report = report.clone();
        vertx.run_on_context(move |vertx| {
            assert!(vertx.current_deployment().is_none());
            let context_id = ExecutionInfo::current()
                .expect("managed callback")
                .context_id;
            let thread = current().id();
            assert_ne!(thread, caller);
            report.send((context_id, thread)).ok();
        });
    }
}

async fn sample_blocking_work(vertx: &Vertx, deployment: &Deployment) -> Result<()> {
    let (notify_start, started) = oneshot::channel();
    let (resume, wait_for_resume) = channel();
    let instance = vertx.clone();
    let task = deployment.spawn(async move {
        let blocking_work = move || {
            let execution = ExecutionInfo::current().expect("managed blocking work");
            notify_start
                .send(execution.context_id)
                .map_err(|_| support::channel_closed("blocking startup"))?;
            wait_for_resume
                .recv()
                .map_err(|_| support::channel_closed("blocking resume"))
        };
        // instance.execute_blocking(blocking_work).await
        let work = instance.execute_blocking(blocking_work);
        work.await
    })?;

    // let context_id = started.await.map_err(|_| support::channel_closed("blocking startup"))?;
    let start_result = started.await;
    let context_id = start_result.map_err(|_| support::channel_closed("blocking startup"))?;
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
    let create_service = || Service {
        started: Some(notify_start),
    };
    // let group = vertx.deploy(create_service).await?;
    let startup = vertx.deploy(create_service);
    let startup_result = startup.await;
    let group = startup_result?;
    let deployment = group.single_member().expect("deploy starts one member");

    // let (execution, owner_thread) = started.await.map_err(|_| support::channel_closed("service startup"))?;
    let start_result = started.await;
    let (execution, owner_thread) =
        start_result.map_err(|_| support::channel_closed("service startup"))?;

    // 调用方的 Tokio blocking 线程在 Vert.x 之外，只负责提交。
    let instance = vertx.clone();
    let target = deployment.clone();
    let (report, mut callbacks) = mpsc::unbounded_channel();
    let submission = tokio::task::spawn_blocking(move || {
        assert!(ExecutionInfo::current().is_none());
        submit_callbacks(&instance, report);
        target.spawn(async move {
            assert_eq!(ExecutionInfo::current(), Some(execution));
            assert_eq!(current().id(), owner_thread);
            Ok(execution.context_id)
        })
    });
    // let deployment_task = submission.await??;
    let join_result = submission.await;
    let submission_result = join_result?;
    let deployment_task = submission_result?;

    // let (first_context, first_thread) = callbacks.recv().await
    //     .ok_or_else(|| support::channel_closed("first callback observation"))?;
    let receive_first = callbacks.recv();
    let first_observation = receive_first.await;
    let (first_context, first_thread) =
        first_observation.ok_or_else(|| support::channel_closed("first callback observation"))?;

    // let (second_context, second_thread) = callbacks.recv().await
    //     .ok_or_else(|| support::channel_closed("second callback observation"))?;
    let receive_second = callbacks.recv();
    let second_observation = receive_second.await;
    let (second_context, second_thread) =
        second_observation.ok_or_else(|| support::channel_closed("second callback observation"))?;

    // let deployment_context = deployment_task.await?;
    let task_result = deployment_task.await;
    let deployment_context = task_result?;
    assert_eq!(first_thread, second_thread);
    assert_ne!(first_context, second_context);
    assert_ne!(first_context, deployment_context);
    println!("instance contexts {first_context} and {second_context} ran on {first_thread:?}");
    println!("targeted task ran in deployment context {deployment_context}");

    // sample_blocking_work(vertx, deployment).await?;
    let demonstration = sample_blocking_work(vertx, deployment);
    let demonstration_result = demonstration.await;
    demonstration_result?;

    // group.stop().await?;
    let stopping = group.stop();
    let stop_result = stopping.await;
    stop_result?;
    assert!(matches!(
        deployment.spawn(async { Ok(()) }),
        Err(VertxError::DeploymentTerminated(_))
    ));
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(2)
        .worker_threads(2)
        .build()?;
    // support::run_and_close(&vertx, run(&vertx)).await
    let scenario = run(&vertx);
    let run_and_close = support::run_and_close(&vertx, scenario);
    run_and_close.await
}
