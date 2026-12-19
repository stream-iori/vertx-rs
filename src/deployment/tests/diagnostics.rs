//! Read-only snapshots, bounded details and lifecycle accounting.

use super::support::{TraceOutput, capture, capture_worker, vertx};
use rstest::rstest;
use std::future::Future;
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::diagnostics::{CloseStage, DiagnosticsOptions, ThreadOperation};
use vertx_rs::{Result, Vertx, VertxError};

#[tokio::test]
async fn diagnostics_are_bounded_and_counts_follow_actual_task_drop() {
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(
            DiagnosticsOptions::default()
                .with_task_details(true)
                .with_max_task_details(2),
        )
        .build()
        .unwrap();
    let (ctx, _) = capture(&vertx).await;
    let before = vertx.diagnostics_snapshot();
    let ok = ctx.context().unwrap().spawn(async { Ok(()) }).unwrap();
    ok.await.unwrap();
    let err = ctx
        .context()
        .unwrap()
        .spawn(async { Err::<(), _>(VertxError::other("task failed")) })
        .unwrap();
    assert!(err.await.is_err());
    let panic = ctx
        .context()
        .unwrap()
        .spawn(async {
            panic!("task panic");
            #[allow(unreachable_code)]
            Ok(())
        })
        .unwrap();
    assert!(matches!(panic.await, Err(VertxError::Panic(_))));
    let mut handles = Vec::new();
    for _ in 0..4 {
        handles.push(
            ctx.context()
                .unwrap()
                .spawn(futures::future::pending::<Result<()>>())
                .unwrap(),
        );
    }
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!(snapshot.active_tasks, before.active_tasks + 4);
    assert_eq!(snapshot.tasks.len(), 2);
    assert!(snapshot.task_details_truncated);
    for handle in handles {
        handle.abort();
        assert!(matches!(handle.await, Err(VertxError::TaskCancelled)));
    }
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!(snapshot.active_tasks, before.active_tasks);
    assert_eq!(snapshot.completed_tasks, before.completed_tasks + 1);
    assert_eq!(snapshot.failed_tasks, before.failed_tasks + 2);
    assert_eq!(snapshot.cancelled_tasks, before.cancelled_tasks + 4);
    vertx.close().await.unwrap();
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!(snapshot.active_tasks, 0);
    assert!(snapshot.tasks.is_empty());
    assert!(snapshot.active_thread_operations.is_empty());
    assert_eq!(snapshot.active_deployments, 0);
    assert_eq!(snapshot.close_stage, CloseStage::Closed);
}

#[tokio::test]
async fn diagnostics_reports_blocked_operations_before_they_return() {
    async fn wait_for_warning(output: &TraceOutput, contains: impl Fn(&str) -> bool) -> bool {
        tokio::time::timeout(Duration::from_secs(2), async {
            while !output.text().lines().any(&contains) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .is_ok()
    }

    let output = TraceOutput::default();
    let dispatch = output.dispatch();
    let vertx = tracing::dispatcher::with_default(&dispatch, || {
        Vertx::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .default_blocking_pool(crate::runtime::BlockingPoolOptions::new(1, 1))
            .blocking_pool("file", crate::runtime::BlockingPoolOptions::new(1, 1))
            .diagnostics(
                DiagnosticsOptions::default()
                    .with_event_loop_threshold(Duration::ZERO)
                    .with_worker_threshold(Duration::ZERO)
                    .with_blocked_thread_check_interval(Some(Duration::from_millis(5))),
            )
            .build()
            .unwrap()
    });
    let (ctx, execution) = capture(&vertx).await;
    let (worker_ctx, _) = capture_worker(&vertx).await;
    let (entered, ready) = oneshot::channel();
    let (release, gate) = std::sync::mpsc::channel();
    let task = tracing::dispatcher::with_default(&dispatch, || {
        ctx.context().unwrap().spawn(async move {
            entered.send(()).ok();
            gate.recv().unwrap();
            Ok(())
        })
    })
    .unwrap();
    ready.await.unwrap();
    let snapshot = vertx.diagnostics_snapshot();
    let task_id = task.id();
    let task_field = format!("task_id={task_id}");
    let is_task = |line: &str| line.split_ascii_whitespace().any(|part| part == task_field);
    let running = "slow synchronous operation still running";
    let ended = "slow synchronous operation returned";
    let poll_warning = |line: &str| line.contains(running) && is_task(line);
    let poll_reported = wait_for_warning(&output, poll_warning).await;

    // Keep all three executors busy. Their diagnostic slots must not overlap.
    let (release_worker, worker_gate) = std::sync::mpsc::channel();
    let (started, running_worker) = oneshot::channel();
    let worker = worker_ctx
        .context()
        .unwrap()
        .spawn(async move {
            started.send(()).unwrap();
            worker_gate.recv().unwrap();
            Ok(())
        })
        .unwrap();
    running_worker.await.unwrap();
    let (release_file, file_gate) = std::sync::mpsc::channel();
    let file = vertx
        .new_context()
        .unwrap()
        .blocking_executor("file")
        .unwrap()
        .spawn(move || {
            file_gate.recv().unwrap();
        })
        .unwrap();

    let blocking_reported = wait_for_warning(&output, |line| {
        line.contains(running) && line.contains("operation=\"blocking\"")
    })
    .await;
    let while_running = output.text();
    let active = vertx.diagnostics_snapshot().active_thread_operations;
    let task_ids = [task_id, worker.id(), file.id()];
    release_file.send(()).unwrap();
    release_worker.send(()).unwrap();
    release.send(()).unwrap();
    file.await.unwrap();
    worker.await.unwrap();
    task.await.unwrap();

    for id in task_ids {
        assert!(active.iter().any(|op| op.task_id == id));
    }
    let operation = snapshot
        .active_thread_operations
        .iter()
        .find(|t| t.task_id == task_id)
        .unwrap();
    assert_eq!(operation.context_id, execution.context_id);
    assert_eq!(operation.operation, ThreadOperation::FuturePoll);
    assert!(poll_reported && blocking_reported, "trace: {while_running}");
    assert_eq!(
        while_running
            .lines()
            .filter(|line| poll_warning(line))
            .count(),
        1
    );
    assert!(
        !output
            .text()
            .lines()
            .any(|line| line.contains(ended) && is_task(line)),
        "trace: {}",
        output.text()
    );
    assert!(snapshot.tasks.is_empty(), "details must be opt-in");
    vertx.close().await.unwrap();
}

#[rstest]
#[case::spawn_local(TaskSubmission::Local)]
#[case::same_event_loop(TaskSubmission::SameEventLoop)]
#[case::cross_thread(TaskSubmission::CrossThread)]
#[case::worker(TaskSubmission::Worker)]
#[tokio::test]
async fn handle_and_diagnostics_use_the_same_task_id(#[case] submission: TaskSubmission) {
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(DiagnosticsOptions::default().with_task_details(true))
        .build()
        .unwrap();
    let (deployment, execution) = if matches!(submission, TaskSubmission::Worker) {
        capture_worker(&vertx).await
    } else {
        capture(&vertx).await
    };
    let (report, observed) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let owner = vertx.clone();
    let task = async move {
        let thread = std::thread::current().id();
        let operation = owner
            .diagnostics_snapshot()
            .active_thread_operations
            .into_iter()
            .find(|operation| operation.thread_id == thread)
            .unwrap();
        report.send(operation).unwrap();
        wait.await.unwrap();
        Ok(())
    };

    let handle = match submission {
        TaskSubmission::Local | TaskSubmission::SameEventLoop => {
            let (send, recv) = oneshot::channel();
            let target = deployment.clone();
            deployment
                .context()
                .unwrap()
                .spawn(async move {
                    let handle = match submission {
                        TaskSubmission::Local => target.context().unwrap().spawn_local(task),
                        _ => target.context().unwrap().spawn(task),
                    }?;
                    send.send(handle).map_err(|_| VertxError::ReplyClosed)?;
                    Ok(())
                })
                .unwrap()
                .await
                .unwrap();
            recv.await.unwrap()
        }
        TaskSubmission::CrossThread | TaskSubmission::Worker => {
            deployment.context().unwrap().spawn(task).unwrap()
        }
    };

    let operation = observed.await.unwrap();
    assert_eq!(operation.task_id, handle.id());
    assert_eq!(operation.context_id, execution.context_id);
    assert_eq!(operation.operation, ThreadOperation::FuturePoll);
    assert!(vertx.diagnostics_snapshot().tasks.iter().any(|record| {
        record.task_id == handle.id()
            && record.context_id == execution.context_id
            && record.deployment_id == Some(deployment.id())
    }));
    release.send(()).unwrap();
    handle.await.unwrap();
    vertx.close().await.unwrap();
}

enum TaskSubmission {
    Local,
    SameEventLoop,
    CrossThread,
    Worker,
}

#[tokio::test]
async fn diagnostics_distinguish_ordered_wait_blocking_queue_and_running_work() {
    use crate::blocking_pool::PoolId;
    use tracing::instrument::WithSubscriber;
    use vertx_rs::diagnostics::{DiagnosticsOptions, TaskStage};
    let output = TraceOutput::default();
    let dispatch = output.dispatch();
    async {
        let vertx = Vertx::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .default_blocking_pool(
                crate::runtime::BlockingPoolOptions::new(1, 3).with_ordered(true),
            )
            .diagnostics(
                DiagnosticsOptions::default()
                    .with_task_details(true)
                    .with_worker_threshold(Duration::ZERO),
            )
            .build()
            .unwrap();
        let (ctx, _) = capture(&vertx).await;
        let (entered, ready) = oneshot::channel();
        let (release, gate) = std::sync::mpsc::channel();
        let context = ctx.context().unwrap();
        let first = context
            .submit_blocking(
                move || {
                    entered.send(()).ok();
                    gate.recv().unwrap();
                },
                PoolId::DEFAULT,
            )
            .unwrap();
        ready.await.unwrap();
        let second = context.submit_blocking(|| (), PoolId::DEFAULT).unwrap();
        let third = vertx.spawn_blocking(|| ()).unwrap();

        let snapshot = vertx.diagnostics_snapshot();
        release.send(()).unwrap();
        first.await.unwrap();
        second.await.unwrap();
        third.await.unwrap();
        assert_eq!(snapshot.running_blocking_tasks, 1);
        assert_eq!(snapshot.waiting_blocking_tasks, 2);
        for stage in [
            TaskStage::BlockingOrderedWait,
            TaskStage::BlockingQueued,
            TaskStage::BlockingRunning,
        ] {
            assert!(
                snapshot.tasks.iter().any(|t| t.stage == stage),
                "missing {stage:?}: {snapshot:?}"
            );
        }
        vertx.close().await.unwrap();
        assert_eq!(vertx.diagnostics_snapshot().running_blocking_tasks, 0);
        assert_eq!(vertx.diagnostics_snapshot().waiting_blocking_tasks, 0);
    }
    .with_subscriber(dispatch)
    .await;
    let text = output.text();
    assert!(!text.contains("blocking dequeued"), "{text}");
    assert!(
        !text.contains("slow synchronous operation returned"),
        "{text}"
    );
}

#[rstest]
#[tokio::test]
async fn diagnostics_keep_detached_blocking_work_until_its_actual_completion(vertx: Vertx) {
    let (ctx, _) = capture(&vertx).await;
    let (send, ready) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let task_vertx = vertx.clone();
    let task = ctx
        .context()
        .unwrap()
        .spawn(async move {
            task_vertx
                .spawn_blocking(move || {
                    send.send(()).ok();
                    wait.recv().unwrap();
                })?
                .await
                .map_err(Into::into)
        })
        .unwrap();
    ready.await.unwrap();
    task.abort();
    assert!(matches!(task.await, Err(VertxError::TaskCancelled)));
    let snapshot = vertx.diagnostics_snapshot();
    release.send(()).unwrap();
    vertx.close().await.unwrap();
    assert_eq!(snapshot.running_blocking_tasks, 1);
    assert_eq!(vertx.diagnostics_snapshot().active_tasks, 0);
}

#[tokio::test]
async fn diagnostics_mark_destructor_panics_failed_and_report_once() {
    let (vertx, mut events) = super::support::reporting_vertx();
    struct DropPanic;
    impl Future for DropPanic {
        type Output = Result<()>;
        fn poll(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }
    impl Drop for DropPanic {
        fn drop(&mut self) {
            panic!("diagnostic drop panic");
        }
    }
    let (ctx, _) = capture(&vertx).await;
    let before = vertx.diagnostics_snapshot().failed_tasks;

    let result = ctx.context().unwrap().spawn(DropPanic).unwrap().await;
    assert!(matches!(result, Err(VertxError::Panic(_))));
    assert_eq!(vertx.diagnostics_snapshot().failed_tasks, before + 1);
    assert!(matches!(events.try_recv().unwrap().1, VertxError::Panic(_)));
    assert!(events.try_recv().is_err());
    vertx.close().await.unwrap();
}
