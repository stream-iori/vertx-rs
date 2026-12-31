//! A task running on either executor inherits the submitting deployment.
use super::support::{capture, vertx};
use rstest::rstest;
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::Vertx;
use vertx_rs::diagnostics::ExecutionInfo;

#[rstest]
#[tokio::test]
async fn timed_task_follows_its_scope(vertx: Vertx) {
    let (owner, execution) = capture(&vertx).await;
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
    vertx.close().await.unwrap();
}
