//! Absolute deadlines, paused time, cancellation and periodic Skip.

use super::support::{capture, capture_worker, runtime};
use rstest::rstest;
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{ExecutionInfo, VertxError, VertxRuntime};

#[rstest]
#[case::event_loop(false)]
#[case::worker(true)]
#[tokio::test]
async fn scheduled_callbacks_follow_their_scope(#[case] on_worker: bool, runtime: VertxRuntime) {
    let vx = runtime.vertx();
    let (owner, execution) = if on_worker {
        capture_worker(vx).await
    } else {
        capture(vx).await
    };
    let (other, _) = capture(vx).await;
    let (started, running) = oneshot::channel();
    let (destroyed, mut dropped) = oneshot::channel();
    let vertx = vx.clone();
    let callback = owner
        .context()
        .unwrap()
        .spawn(async move {
            let mut started = Some(started);
            let guard = std::mem::DropGuard::new(destroyed, move |destroyed| {
                assert_eq!(ExecutionInfo::current(), Some(execution));
                destroyed.send(()).unwrap();
            });
            vertx.set_periodic(Duration::ZERO, Duration::from_secs(60), move |vertx| {
                let _ = &guard;
                assert_eq!(ExecutionInfo::current(), Some(execution));
                assert_eq!(
                    vertx.current_deployment().map(|deployment| deployment.id()),
                    execution.deployment_id
                );
                started.take().unwrap().send(()).unwrap();
                Ok(())
            })
        })
        .unwrap()
        .await
        .unwrap();
    let (other_started, other_running) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    let vertx = vx.clone();
    let other_timer = other
        .context()
        .unwrap()
        .spawn(async move {
            vertx.set_timer(Duration::ZERO, move |_| async move {
                other_started.send(()).unwrap();
                gate.await.unwrap();
                Ok(())
            })
        })
        .unwrap()
        .await
        .unwrap();

    running.await.unwrap();
    other_running.await.unwrap();
    owner.stop().await.unwrap();
    dropped.try_recv().unwrap();
    assert!(matches!(callback.await, Err(VertxError::TimerCancelled)));
    release.send(()).unwrap();
    other_timer.await.unwrap();

    let never = |_| async { panic!("invalid or stopped timer ran") };
    assert!(matches!(
        vx.set_periodic(Duration::ZERO, Duration::ZERO, never),
        Err(VertxError::InvalidOptions(_))
    ));
    assert!(matches!(
        vx.set_timer(Duration::MAX, never),
        Err(VertxError::InvalidOptions(_))
    ));
    runtime.close().await.unwrap();
    assert!(matches!(
        vx.set_timer(Duration::ZERO, never),
        Err(VertxError::VertxClosed)
    ));
}
