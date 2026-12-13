//! Tokio time belongs to the polling runtime. The stop signal belongs to the calling scope.
use super::support::{runtime, start_local};
use rstest::rstest;
use std::{cell::Cell, rc::Rc, time::Duration};
use tokio::sync::oneshot;
use tokio::time::{self, Instant, MissedTickBehavior};
use vertx_rs::{VertxError, VertxRuntime, diagnostics::ExecutionInfo};

#[tokio::test]
async fn native_ticks_can_borrow_local_state_and_stop_without_reporting_errors() {
    let (runtime, mut errors) = super::support::reporting_runtime();

    let (notify, started) = oneshot::channel();
    let (owner, handle) = start_local(runtime.vertx(), move |ctx| async move {
        let state = Rc::new(Cell::new(0));
        let thread = std::thread::current().id();
        let context = ExecutionInfo::current();
        let context_handle = ctx.handle();
        ctx.spawn(async move {
            let mut ticks = time::interval(Duration::from_secs(60));
            let mut notify = Some(notify);
            while context_handle
                .run_until_stopping(ticks.tick())
                .await
                .is_some()
            {
                state.set(state.get() + 1);
                assert_eq!(thread, std::thread::current().id());
                assert_eq!(context, ExecutionInfo::current());
                notify.take().unwrap().send(()).unwrap();
            }
            state.get()
        })
    })
    .await;
    started.await.unwrap();
    owner.stop().await.unwrap();
    assert_eq!(handle.await.unwrap(), 1);
    runtime.close().await.unwrap();
    assert!(errors.try_recv().is_err());
}

#[tokio::test]
async fn captured_scope_wins_a_tie_even_when_first_polled_elsewhere() {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let (first, wait) = start_local(vertx, |ctx| async move {
        Ok(ctx.run_until_stopping(async { panic!("operation polled after stop") }))
    })
    .await;
    let (_, other) = start_local(vertx, |ctx| async move {
        Ok(ctx.run_until_stopping(async { 42 }))
    })
    .await;
    first.stop().await.unwrap();
    assert_eq!(wait.await, None::<()>);
    assert_eq!(other.await, Some(42));
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test(start_paused = true)]
async fn deadline_and_missed_tick_policy_are_chosen_by_the_caller(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let period = Duration::from_millis(100);
    let start = Instant::now();
    let wait = vertx.run_until_stopping(time::sleep_until(start + period));
    time::advance(period * 3).await;
    assert_eq!(wait.await, Some(()));
    for (policy, next) in [
        (MissedTickBehavior::Burst, 100),
        (MissedTickBehavior::Skip, 400),
        (MissedTickBehavior::Delay, 450),
    ] {
        let start = Instant::now();
        let mut ticks = time::interval_at(start, period);
        ticks.set_missed_tick_behavior(policy);
        time::advance(Duration::from_millis(350)).await;
        assert_eq!(vertx.run_until_stopping(ticks.tick()).await, Some(start));
        assert_eq!(
            vertx.run_until_stopping(ticks.tick()).await,
            Some(start + Duration::from_millis(next))
        );
    }
    time::resume();
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn external_spawn_is_managed_and_can_finish_the_current_iteration(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let (entered, ready) = oneshot::channel();
    let (release, resume) = oneshot::channel();
    let services = vertx.clone();
    let task = vertx
        .spawn(async move {
            let ctx = ExecutionInfo::current().unwrap();
            assert_eq!(ctx.deployment_id, None);
            let mut ticks = time::interval(Duration::from_secs(60));
            services.run_until_stopping(ticks.tick()).await.unwrap();
            entered.send(()).unwrap();
            resume.await.unwrap();
            assert_eq!(ExecutionInfo::current(), Some(ctx));
            assert_eq!(services.run_until_stopping(ticks.tick()).await, None);
            42
        })
        .unwrap();
    ready.await.unwrap();
    runtime.begin_close().unwrap();
    let close = runtime.wait_closed();
    release.send(()).unwrap();
    close.await.unwrap();
    assert_eq!(task.await.unwrap(), 42);
    assert!(matches!(
        vertx.spawn(async {}),
        Err(VertxError::VertxClosed)
    ));
}

#[rstest]
#[tokio::test]
async fn cross_instance_spawn_tracks_the_target_and_a_private_signal_finishes_the_iteration(
    runtime: VertxRuntime,
) {
    let target = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = target.vertx().clone();
    let (quit, finish) = oneshot::channel();
    let (entered, running) = oneshot::channel();
    let (release, resume) = oneshot::channel();
    let (source, task) = start_local(runtime.vertx(), move |_| async move {
        let stop = vertx.wait_for_stop_signal();
        vertx.spawn(async move {
            assert_eq!(ExecutionInfo::current().unwrap().deployment_id, None);
            tokio::pin!(stop, finish);
            let mut ticks = time::interval(Duration::from_secs(60));
            let mut first = Some((entered, resume));
            let mut count = 0;
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stop => panic!("wrong scope stopped the task"),
                    _ = &mut finish => break,
                    _ = ticks.tick() => {
                        let (entered,resume)=first.take().unwrap();
                        entered.send(()).unwrap();
                        resume.await.unwrap();
                        count+=1;
                    }
                }
            }
            count
        })
    })
    .await;
    running.await.unwrap();
    source.stop().await.unwrap();
    runtime.close().await.unwrap();
    quit.send(()).unwrap();
    release.send(()).unwrap();
    assert_eq!(
        time::timeout_at(Instant::now() + Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap(),
        1
    );
    target.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn cancelling_a_timed_task_drops_user_state_before_completion(runtime: VertxRuntime) {
    let (entered, ready) = oneshot::channel();
    let (notify, mut dropped) = oneshot::channel();
    let task = runtime
        .vertx()
        .spawn(async move {
            let execution = ExecutionInfo::current().unwrap();
            let _guard = std::mem::DropGuard::new(notify, move |report| {
                assert_eq!(ExecutionInfo::current(), Some(execution));
                report.send(()).unwrap();
            });
            entered.send(()).unwrap();
            time::sleep(Duration::from_secs(60)).await;
        })
        .unwrap();
    ready.await.unwrap();
    task.abort();
    assert!(matches!(
        task.await,
        Err(vertx_rs::task::JoinError::Cancelled)
    ));
    dropped.try_recv().unwrap();
    runtime.close().await.unwrap();
}
