//! Absolute deadlines, paused time, cancellation and periodic Skip.

use super::support::{capture, vx};
use rstest::rstest;
use std::time::Duration;
use vertx_rs::{Vertx, VertxError};

#[rstest]
#[tokio::test(start_paused = true)]
async fn delayed_timer_stays_completed_after_close(vx: Vertx) {
    let mut timer = vx.timer(Duration::from_millis(100)).unwrap();
    let initial_poll = std::pin::Pin::new(&mut timer);
    assert!(futures::poll!(initial_poll).is_pending());
    tokio::time::advance(Duration::from_millis(200)).await;
    tokio::time::timeout(Duration::from_millis(1), &mut timer)
        .await
        .unwrap()
        .unwrap();
    tokio::time::resume();
    vx.close().await.unwrap();
    timer.cancel();
    assert!(!timer.is_cancelled());
}

#[tokio::test]
async fn timers_follow_their_deployment_on_a_shared_event_loop() {
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let (first, first_execution) = capture(&vx).await;
    let (second, second_execution) = capture(&vx).await;
    assert_eq!(
        first_execution.event_loop_id,
        second_execution.event_loop_id
    );
    let vertx = vx.clone();
    let (timer, mut periodic, sleep) = first
        .spawn(async move {
            Ok((
                vertx.timer(Duration::from_secs(99))?,
                vertx.periodic(Duration::ZERO, Duration::from_secs(1))?,
                vertx.sleep(Duration::from_secs(99)),
            ))
        })
        .unwrap()
        .await
        .unwrap();
    let vertx = vx.clone();
    let other = second
        .spawn(async move { vertx.timer(Duration::from_secs(99)) })
        .unwrap()
        .await
        .unwrap();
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
    vx.close().await.unwrap();
    assert!(other.is_cancelled());
}

#[rstest]
#[tokio::test(start_paused = true)]
async fn managed_sleep_keeps_its_deadline_when_first_polled_outside(vx: Vertx) {
    let sleep = vx
        .run_on_context(|vertx| async move { Ok(vertx.sleep(Duration::from_secs(60))) })
        .unwrap()
        .await
        .unwrap();
    tokio::time::advance(Duration::from_secs(61)).await;
    tokio::time::timeout(Duration::from_millis(1), sleep)
        .await
        .unwrap()
        .unwrap();
    tokio::time::resume();
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test(start_paused = true)]
async fn periodic_ticks_at_intervals_and_skips_missed_ticks(vx: Vertx) {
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
    vx.close().await.unwrap();
}

#[test]
fn timers_created_and_cancelled_without_a_runtime_stay_cancelled_when_due() {
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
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
            vx.close().await.unwrap();
        });
}

#[rstest]
#[tokio::test]
async fn out_of_range_deadlines_leave_the_scope_usable(vx: Vertx) {
    let (deployment, _) = capture(&vx).await;
    let vertx = vx.clone();
    let check = async move {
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
    deployment.spawn(check).unwrap().await.unwrap();
    deployment.stop().await.unwrap();
    vx.close().await.unwrap();
}
