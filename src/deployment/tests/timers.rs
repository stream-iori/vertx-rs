//! A task running on either executor inherits the submitting deployment.
use super::support::{capture, capture_worker, runtime};
use rstest::rstest;
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{VertxRuntime, diagnostics::ExecutionInfo};

#[rstest]
#[case::event_loop(false)]
#[case::worker(true)]
#[tokio::test]
async fn timed_task_follows_its_scope(#[case] on_worker: bool, runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let (owner, execution) = if on_worker {
        capture_worker(vertx).await
    } else {
        capture(vertx).await
    };
    let (started, running) = oneshot::channel();
    let (destroyed, mut dropped) = oneshot::channel();
    let context_handle = crate::ContextHandle::new(owner.context().unwrap());
    let task = owner
        .context()
        .unwrap()
        .spawn(async move {
            let timer_context = context_handle.clone();
            context_handle.spawn(async move {
                let guard = std::mem::DropGuard::new(destroyed, move |tx| {
                    assert_eq!(ExecutionInfo::current(), Some(execution));
                    tx.send(()).unwrap();
                });
                tokio::time::sleep(Duration::from_millis(1)).await;
                assert_eq!(ExecutionInfo::current(), Some(execution));
                started.send(()).unwrap();
                assert!(
                    timer_context
                        .run_until_stopping(tokio::time::sleep(Duration::from_secs(60)))
                        .await
                        .is_none()
                );
                drop(guard);
            })
        })
        .unwrap()
        .await
        .unwrap();
    running.await.unwrap();
    owner.stop().await.unwrap();
    dropped.try_recv().unwrap();
    task.await.unwrap();
    runtime.close().await.unwrap();
}
