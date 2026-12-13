//! Immediate admission, ordering, cancellation and reentrant joins.
use super::support::{runtime, start_local};
use rstest::rstest;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::Duration,
};
use tokio::sync::oneshot;
use vertx_rs::{
    VertxError, VertxRuntime,
    diagnostics::{ExecutionInfo, ExecutorThread},
    task::JoinError,
};

#[rstest]
#[case::one_worker(false)]
#[case::same_ordered_lane(true)]
#[tokio::test]
async fn reentry_rejects_join_without_rejecting_submission(#[case] ordered: bool) {
    let runtime = VertxRuntime::builder()
        .worker_threads(if ordered { 2 } else { 1 })
        .event_loop_threads(1)
        .build()
        .unwrap();
    let context_handle = runtime.vertx().new_context().unwrap();
    let nested = context_handle.clone();
    let (send, recv) = oneshot::channel();
    let outer = context_handle
        .spawn_ordered_blocking(move || {
            let mut task = if ordered {
                nested.spawn_ordered_blocking(|| 42)
            } else {
                nested.spawn_blocking(|| 42)
            }
            .unwrap();
            assert!(matches!(
                futures::executor::block_on(&mut task),
                Err(JoinError::WouldDeadlock)
            ));
            send.send(task).ok();
        })
        .unwrap();
    outer.await.unwrap();
    assert_eq!(recv.await.unwrap().await.unwrap(), 42);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn deployment_offloads_blocking_work_and_restores_its_own_context(runtime: VertxRuntime) {
    let (deployment, context_handle) = start_local(runtime.vertx(), |ctx| async move {
        let info = ExecutionInfo::current().unwrap();
        let thread = std::thread::current().id();
        let task = ctx.spawn_blocking(move || {
            let execution = ExecutionInfo::current().unwrap();
            assert_eq!(execution.executor_thread, ExecutorThread::Worker);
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
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn ordered_submission_is_fifo_even_when_handles_are_awaited_in_reverse(
    runtime: VertxRuntime,
) {
    let context_handle = runtime.vertx().new_context().unwrap();
    let (tx, rx) = mpsc::channel();
    let jobs: Vec<_> = (0..64)
        .map(|i| {
            let sender = tx.clone();
            context_handle
                .spawn_ordered_blocking(move || sender.send(i).unwrap())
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
    runtime.close().await.unwrap();
}

#[rstest]
#[case::parallel_default(false)]
#[case::independent_ordered_lanes(true)]
#[tokio::test]
async fn independent_jobs_run_before_join(#[case] ordered: bool, runtime: VertxRuntime) {
    let vertx = runtime.vertx();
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
                lane.spawn_ordered_blocking(work)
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
    runtime.close().await.unwrap();
}

#[rstest]
#[case::worker_queue(false)]
#[case::ordered_queue(true)]
#[tokio::test]
async fn abort_skips_an_unstarted_closure_and_does_not_interrupt_a_running_one(
    #[case] ordered: bool,
) {
    let runtime = VertxRuntime::builder()
        .worker_threads(1)
        .event_loop_threads(1)
        .build()
        .unwrap();
    let context_handle = runtime.vertx().new_context().unwrap();
    let (enter, ready) = oneshot::channel();
    let (release, wait) = mpsc::channel();
    let slots = Arc::new(tokio::sync::Semaphore::new(2));
    let running_permit = slots.clone().try_acquire_owned().unwrap();
    let started = context_handle
        .spawn_ordered_blocking(move || {
            let _permit = running_permit;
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
    let queued_permit = slots.clone().try_acquire_owned().unwrap();
    let work = move || {
        let _permit = queued_permit;
        let _guard = guard;
        flag.store(true, Ordering::SeqCst);
    };
    let queued = if ordered {
        context_handle.spawn_ordered_blocking(work)
    } else {
        context_handle.spawn_blocking(work)
    }
    .unwrap();
    queued.abort_handle().abort();
    started.abort();
    assert!(!started.is_finished());
    assert_eq!(slots.available_permits(), 0);
    release.send(()).unwrap();
    assert_eq!(started.await.unwrap(), 42);
    assert!(queued.await.unwrap_err().is_cancelled());
    dropped.try_recv().unwrap();
    assert_eq!(slots.available_permits(), 2);
    assert!(!executed.load(Ordering::SeqCst));
    runtime.close().await.unwrap();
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
        VertxRuntime::builder()
            .event_loop_threads(1)
            .worker_threads(workers)
            .build()
            .unwrap()
    };
    let runtime = build();
    let other = cross_instance.then(build);
    let (send, recv) = oneshot::channel();
    runtime
        .vertx()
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
    let caller = other.as_ref().unwrap_or(&runtime).vertx();
    let (first, job) = caller
        .spawn_blocking(move || {
            // One poll also terminates on a broken implementation with no deadlock check.
            ((&mut job).now_or_never(), job)
        })
        .unwrap()
        .await
        .unwrap();
    if workers == 1 && !cross_instance {
        assert!(matches!(first, Some(Err(JoinError::WouldDeadlock))));
    } else {
        assert!(first.is_none());
    }
    release.send(()).unwrap();
    assert_eq!(job.await.unwrap(), 42);

    // A completed task no longer needs its Worker.
    let completed = context_handle.spawn(async { 7 }).unwrap();
    context_handle.spawn(async {}).unwrap().await.unwrap();
    assert!(completed.is_finished());
    let result = runtime
        .vertx()
        .spawn_blocking(move || futures::executor::block_on(completed))
        .unwrap()
        .await
        .unwrap();
    assert_eq!(result.unwrap(), 7);
    if let Some(other) = other {
        other.close().await.unwrap();
    }
    runtime.close().await.unwrap();
}
