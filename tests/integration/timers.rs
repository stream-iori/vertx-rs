//! Absolute deadlines, paused time, cancellation and periodic Skip.

use super::support::{call_on_context, runtime};
use rstest::rstest;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use vertx_rs::{ExecutionInfo, Result, ShutdownOptions, Vertx, VertxError, VertxRuntime};

#[rstest]
#[tokio::test(start_paused = true)]
async fn delayed_timer_stays_completed_after_close(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    let mut timer = vx.timer(Duration::from_millis(100)).unwrap();
    let initial_poll = std::pin::Pin::new(&mut timer);
    assert!(futures::poll!(initial_poll).is_pending());
    tokio::time::advance(Duration::from_millis(200)).await;
    tokio::time::timeout(Duration::from_millis(1), &mut timer)
        .await
        .unwrap()
        .unwrap();
    tokio::time::resume();
    runtime.close().await.unwrap();
    timer.cancel();
    assert!(!timer.is_cancelled());
}

#[tokio::test]
async fn timers_follow_their_deployment_on_a_shared_event_loop() {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vx = runtime.vertx();
    let (first, (first_execution, timer, mut periodic, sleep)) =
        super::support::start_local(vx, |vertx| async move {
            Ok((
                ExecutionInfo::current().unwrap(),
                vertx.timer(Duration::from_secs(99))?,
                vertx.periodic(Duration::ZERO, Duration::from_secs(1))?,
                vertx.sleep(Duration::from_secs(99)),
            ))
        })
        .await;
    let (_second, (second_execution, other)) =
        super::support::start_local(vx, |vertx| async move {
            Ok((
                ExecutionInfo::current().unwrap(),
                vertx.timer(Duration::from_secs(99))?,
            ))
        })
        .await;
    assert_eq!(
        first_execution.event_loop_id,
        second_execution.event_loop_id
    );
    first.stop().await.unwrap();
    assert!(!other.is_cancelled());
    assert!(timer.is_cancelled());
    assert!(periodic.is_cancelled());
    assert!(matches!(timer.await, Err(VertxError::TimerCancelled)));
    assert!(matches!(sleep.await, Err(VertxError::TimerCancelled)));
    assert!(matches!(
        periodic.tick().await,
        Err(VertxError::TimerCancelled)
    ));
    runtime.close().await.unwrap();
    assert!(other.is_cancelled());
}

#[rstest]
#[tokio::test(start_paused = true)]
async fn managed_sleep_keeps_its_deadline_when_first_polled_outside(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    let sleep = call_on_context(vx, |vertx| Ok(vertx.sleep(Duration::from_secs(60))))
        .await
        .unwrap();
    tokio::time::advance(Duration::from_secs(61)).await;
    tokio::time::timeout(Duration::from_millis(1), sleep)
        .await
        .unwrap()
        .unwrap();
    tokio::time::resume();
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test(start_paused = true)]
async fn periodic_ticks_at_intervals_and_skips_missed_ticks(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    let period = Duration::from_millis(10);
    let start = tokio::time::Instant::now();
    let mut periodic = vx.periodic(period, period).unwrap();
    for tick in 1..=2 {
        periodic.tick().await.unwrap();
        assert!(start.elapsed() >= period * tick);
    }
    tokio::time::advance(Duration::from_millis(95)).await;
    periodic.tick().await.unwrap();
    let before = tokio::time::Instant::now();
    periodic.tick().await.unwrap();
    assert!(before.elapsed() >= Duration::from_millis(5));
    periodic.cancel();
    assert!(periodic.is_cancelled());
    assert!(matches!(
        periodic.tick().await,
        Err(VertxError::TimerCancelled)
    ));
    tokio::time::resume();
    runtime.close().await.unwrap();
}

#[test]
fn timers_created_and_cancelled_without_a_runtime_stay_cancelled_when_due() {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vx = runtime.vertx();
    assert!(matches!(
        vx.periodic(Duration::ZERO, Duration::ZERO),
        Err(VertxError::InvalidOptions(_))
    ));
    let timer = vx.timer(Duration::ZERO).unwrap();
    let mut periodic = vx.periodic(Duration::ZERO, Duration::from_secs(1)).unwrap();
    timer.cancel();
    periodic.cancel();
    assert!(timer.is_cancelled());
    assert!(periodic.is_cancelled());
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            assert!(matches!(timer.await, Err(VertxError::TimerCancelled)));
            assert!(matches!(
                periodic.tick().await,
                Err(VertxError::TimerCancelled)
            ));
            runtime.close().await.unwrap();
        });
}

#[rstest]
#[tokio::test]
async fn out_of_range_deadlines_leave_the_scope_usable(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    let check = |vertx: Vertx| async move {
        assert!(matches!(
            vertx.timer(Duration::MAX),
            Err(VertxError::InvalidOptions(_))
        ));
        for (initial, period) in [
            (Duration::MAX, Duration::from_secs(1)),
            (Duration::ZERO, Duration::MAX),
        ] {
            assert!(matches!(
                vertx.periodic(initial, period),
                Err(VertxError::InvalidOptions(_))
            ));
        }
        vertx.timer(Duration::ZERO)?.await
    };
    assert!(matches!(
        vx.timer(Duration::MAX),
        Err(VertxError::InvalidOptions(_))
    ));
    let (deployment, ()) = super::support::start_local(vx, check).await;
    deployment.stop().await.unwrap();
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn timer_cancel_wins_before_the_first_trigger_but_leaves_an_active_callback_running() {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vx = runtime.vertx();
    let (entered, started) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let occupy_loop = call_on_context(vx, move |vertx| {
        vertx.spawn_local(async move {
            entered.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(3)).unwrap();
            Ok(())
        })
    })
    .await
    .unwrap();
    started.await.unwrap();
    let cancelled = vx
        .set_timer(Duration::ZERO, |_| -> Result<()> {
            panic!("cancelled before the due tick could start");
        })
        .unwrap();
    cancelled.cancel();
    release.send(()).unwrap();
    occupy_loop.await.unwrap();
    assert!(matches!(cancelled.await, Err(VertxError::TimerCancelled)));

    let (entered, started) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let timer = vx
        .set_timer(Duration::ZERO, move |vertx| async move {
            assert!(vertx.current_deployment().is_none());
            let execution = ExecutionInfo::current().unwrap();
            let thread = std::thread::current().id();
            entered.send(()).unwrap();
            wait.await.unwrap();
            assert_eq!(ExecutionInfo::current(), Some(execution));
            assert_eq!(std::thread::current().id(), thread);
            Ok(())
        })
        .unwrap();
    started.await.unwrap();
    timer.cancel();
    release.send(()).unwrap();
    timer.await.unwrap();

    let (send, fired) = oneshot::channel();
    drop(
        vx.set_timer(Duration::ZERO, move |_| {
            send.send(()).unwrap();
            Ok(())
        })
        .unwrap(),
    );
    tokio::time::timeout(Duration::from_secs(2), fired)
        .await
        .unwrap()
        .unwrap();
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn periodic_callbacks_drain_serially_and_report_errors(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    let (reports, mut errors) = mpsc::unbounded_channel();
    runtime
        .set_exception_handler(move |error| reports.send(error.clone()).unwrap())
        .unwrap();
    let period = Duration::from_millis(5);
    let (entered, mut started) = mpsc::unbounded_channel();
    let (release, wait) = oneshot::channel();
    let (destroyed, mut dropped) = oneshot::channel();
    let guard = std::mem::DropGuard::new(destroyed, |destroyed| destroyed.send(()).unwrap());
    let mut wait = Some(wait);
    let timer = vx
        .set_periodic(Duration::ZERO, period, move |_| {
            let _ = &guard;
            entered.send(()).unwrap();
            let wait = wait
                .take()
                .expect("callback must finish before the next trigger");
            async move {
                wait.await.unwrap();
                Ok(())
            }
        })
        .unwrap();
    started.recv().await.unwrap();
    tokio::time::sleep(period * 4).await;
    assert!(matches!(
        started.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    timer.cancel();
    release.send(()).unwrap();
    assert!(matches!(timer.await, Err(VertxError::TimerCancelled)));
    dropped.try_recv().unwrap();
    assert!(matches!(
        errors.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    let mut ticks = 0;
    let failing = vx
        .set_periodic(Duration::ZERO, period, move |_| {
            ticks += 1;
            if ticks == 1 {
                Ok(())
            } else {
                Err(VertxError::Other("periodic callback failed".into()))
            }
        })
        .unwrap();
    assert!(
        matches!(failing.await, Err(VertxError::Other(message)) if message == "periodic callback failed")
    );
    assert!(
        matches!(errors.try_recv(), Ok(VertxError::Other(message)) if message == "periodic callback failed")
    );
    assert!(matches!(
        errors.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn close_waits_for_an_active_timer_callback_to_be_dropped() {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .shutdown_options(ShutdownOptions {
            task_drain_grace: Duration::ZERO,
        })
        .build()
        .unwrap();
    let vx = runtime.vertx();
    let (started, running) = oneshot::channel();
    let (destroyed, mut dropped) = oneshot::channel();
    let timer = vx
        .set_timer(Duration::ZERO, move |_| async move {
            let execution = ExecutionInfo::current().unwrap();
            let thread = std::thread::current().id();
            let _guard = std::mem::DropGuard::new(destroyed, move |destroyed| {
                assert_eq!(ExecutionInfo::current(), Some(execution));
                assert_eq!(std::thread::current().id(), thread);
                destroyed.send(()).unwrap();
            });
            started.send(()).unwrap();
            std::future::pending().await
        })
        .unwrap();
    running.await.unwrap();
    runtime.close().await.unwrap();
    dropped.try_recv().unwrap();
    assert!(matches!(timer.await, Err(VertxError::TaskCancelled)));
}
