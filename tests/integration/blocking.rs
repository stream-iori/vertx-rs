//! Immediate admission, ordering, cancellation and reentrant joins.
#[path = "blocking/pools.rs"]
mod pools;
use super::support::{start_local, vertx};
use rstest::rstest;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::diagnostics::{ExecutionInfo, ExecutorThread};
use vertx_rs::runtime::BlockingPoolOptions;
use vertx_rs::task::JoinError;
use vertx_rs::{Vertx, VertxError};

#[rstest]
#[case::one_blocking_thread(false)]
#[case::same_ordered_lane(true)]
#[tokio::test]
async fn reentry_rejects_join_without_rejecting_submission(#[case] ordered: bool) {
    let vertx = Vertx::builder()
        .default_blocking_pool(
            BlockingPoolOptions::new(if ordered { 2 } else { 1 }, 2).with_ordered(ordered),
        )
        .event_loop_threads(1)
        .build()
        .unwrap();
    let context_handle = vertx.new_context().unwrap();
    let nested = context_handle.clone();
    let (send, recv) = oneshot::channel();
    let outer = context_handle
        .spawn_blocking(move || {
            let mut task = nested.spawn_blocking(|| 42).unwrap();
            assert!(matches!(
                futures::executor::block_on(&mut task),
                Err(JoinError::WouldDeadlock)
            ));
            send.send(task).ok();
        })
        .unwrap();
    outer.await.unwrap();
    assert_eq!(recv.await.unwrap().await.unwrap(), 42);
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn deployment_offloads_blocking_work_and_restores_its_own_context(vertx: Vertx) {
    let (deployment, context_handle) = start_local(&vertx, |ctx| async move {
        let info = ExecutionInfo::current().unwrap();
        let thread = std::thread::current().id();
        let task = ctx.spawn_blocking(move || {
            let execution = ExecutionInfo::current().unwrap();
            assert_eq!(execution.executor_thread, ExecutorThread::Blocking);
            assert_eq!(execution.context_id, info.context_id);
            assert_eq!(execution.deployment_id, info.deployment_id);
            assert_ne!(std::thread::current().id(), thread);
            assert!(vertx_rs::EventLoopContext::try_current().is_err());
            42
        })?;
        assert_eq!(task.await?, 42);
        assert_eq!(ExecutionInfo::current(), Some(info));
        Ok(ctx.handle())
    })
    .await;
    deployment.stop().await.unwrap();
    assert!(
        matches!(context_handle.spawn_blocking(||()),Err(VertxError::DeploymentUnavailable(id)) if id==deployment.id())
    );
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn ordered_submission_is_fifo_even_when_handles_are_awaited_in_reverse() {
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .default_blocking_pool(BlockingPoolOptions::new(2, 64).with_ordered(true))
        .build()
        .unwrap();
    let context_handle = vertx.new_context().unwrap();
    let (tx, rx) = mpsc::channel();
    let jobs: Vec<_> = (0..64)
        .map(|i| {
            let sender = tx.clone();
            context_handle
                .spawn_blocking(move || sender.send(i).unwrap())
                .unwrap()
        })
        .collect();
    for job in jobs.into_iter().rev() {
        job.await.unwrap();
    }
    assert_eq!(
        rx.try_iter().collect::<Vec<_>>(),
        (0..64).collect::<Vec<_>>()
    );
    vertx.close().await.unwrap();
}

#[rstest]
#[case::parallel_default(false)]
#[case::independent_ordered_lanes(true)]
#[tokio::test]
async fn independent_jobs_run_before_join(#[case] ordered: bool) {
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .default_blocking_pool(BlockingPoolOptions::new(2, 2).with_ordered(ordered))
        .build()
        .unwrap();
    let context_handle = vertx.new_context().unwrap();
    let other = vertx.new_context().unwrap();
    let (entered, mut running) = tokio::sync::mpsc::unbounded_channel();
    let mut handles = vec![];
    let mut senders = vec![];
    for lane in [&context_handle, &other] {
        let (tx, rx) = mpsc::channel();
        senders.push(tx);
        let ready = entered.clone();
        let work = move || {
            ready.send(std::thread::current().id()).unwrap();
            rx.recv_timeout(Duration::from_secs(4)).unwrap();
        };
        handles.push(
            if ordered {
                lane.spawn_blocking(work)
            } else {
                context_handle.spawn_blocking(work)
            }
            .unwrap(),
        );
    }
    assert_ne!(running.recv().await.unwrap(), running.recv().await.unwrap());
    for tx in senders {
        tx.send(()).unwrap();
    }
    for handle in handles {
        handle.await.unwrap();
    }
    vertx.close().await.unwrap();
}

#[rstest]
#[case::parallel_queue(false)]
#[case::ordered_queue(true)]
#[tokio::test]
async fn abort_skips_an_unstarted_closure_and_does_not_interrupt_a_running_one(
    #[case] ordered: bool,
) {
    let vertx = Vertx::builder()
        .worker_threads(1)
        .default_blocking_pool(BlockingPoolOptions::new(1, 2).with_ordered(ordered))
        .event_loop_threads(1)
        .build()
        .unwrap();
    let context_handle = vertx.new_context().unwrap();
    let (enter, ready) = oneshot::channel();
    let (release, wait) = mpsc::channel();
    let started = context_handle
        .spawn_blocking(move || {
            enter.send(()).unwrap();
            wait.recv().unwrap();
            42
        })
        .unwrap();
    ready.await.unwrap();
    let executed = Arc::new(AtomicBool::new(false));
    let flag = executed.clone();
    let (send, mut dropped) = oneshot::channel();
    let guard = std::mem::DropGuard::new(send, |tx| tx.send(()).unwrap());
    let work = move || {
        let _guard = guard;
        flag.store(true, Ordering::SeqCst);
    };
    let queued = context_handle.spawn_blocking(work).unwrap();
    queued.abort_handle().abort();
    started.abort();
    assert!(!started.is_finished());
    assert!(matches!(
        context_handle.spawn_blocking(|| ()),
        Err(VertxError::Overloaded { max_tasks: 2, .. })
    ));
    release.send(()).unwrap();
    assert_eq!(started.await.unwrap(), 42);
    assert!(queued.await.unwrap_err().is_cancelled());
    dropped.try_recv().unwrap();
    let (release, wait) = mpsc::channel();
    let first = context_handle
        .spawn_blocking(move || wait.recv().unwrap())
        .unwrap();
    let second = context_handle.spawn_blocking(|| ()).unwrap();
    release.send(()).unwrap();
    first.await.unwrap();
    second.await.unwrap();
    assert!(!executed.load(Ordering::SeqCst));
    vertx.close().await.unwrap();
}

#[rstest]
#[case::only_worker(1, false)]
#[case::spare_worker(2, false)]
#[case::other_instance(1, true)]
#[tokio::test]
async fn blocking_wait_for_worker_future_checks_the_target_pool(
    #[case] workers: usize,
    #[case] cross_instance: bool,
) {
    use futures::FutureExt;
    let build = || {
        Vertx::builder()
            .event_loop_threads(1)
            .worker_threads(workers)
            .build()
            .unwrap()
    };
    let vertx = build();
    let other = cross_instance.then(build);
    let (send, recv) = oneshot::channel();
    vertx
        .deploy_worker(super::support::worker(move |ctx| async move {
            send.send(ctx.handle()).ok();
            Ok(())
        }))
        .await
        .unwrap();
    let context_handle = recv.await.unwrap();
    let (release, wait) = oneshot::channel();
    let mut job = context_handle
        .spawn(async move {
            wait.await.unwrap();
            42
        })
        .unwrap();
    let caller = other.as_ref().unwrap_or(&vertx);
    let (first, job) = caller
        .spawn_blocking(move || {
            // One poll also terminates on a broken implementation with no deadlock check.
            ((&mut job).now_or_never(), job)
        })
        .unwrap()
        .await
        .unwrap();
    assert!(first.is_none(), "blocking closures use a different pool");
    release.send(()).unwrap();
    assert_eq!(job.await.unwrap(), 42);

    // A completed task no longer needs its Worker.
    let completed = context_handle.spawn(async { 7 }).unwrap();
    context_handle.spawn(async {}).unwrap().await.unwrap();
    assert!(completed.is_finished());
    let result = vertx
        .spawn_blocking(move || futures::executor::block_on(completed))
        .unwrap()
        .await
        .unwrap();
    assert_eq!(result.unwrap(), 7);
    if let Some(other) = other {
        other.close().await.unwrap();
    }
    vertx.close().await.unwrap();
}
