//! Default blocking pool, admission and non-preemptible work.

use super::WorkerDropProbe;
use super::support::capture;
use crate::blocking_pool::PoolId;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::oneshot;
use vertx_rs::{Vertx, VertxError};

#[tokio::test]
async fn queued_blocking_operation_is_skipped_after_scope_cancellation() {
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .default_blocking_pool(crate::runtime::BlockingPoolOptions::new(1, 2))
        .build()
        .unwrap();
    let (deployment, _) = capture(&vertx).await;
    let (entered, started) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let context = deployment.context().unwrap();
    let first = context
        .submit_blocking(
            move || {
                entered.send(()).ok();
                wait.recv().unwrap();
                42
            },
            PoolId::DEFAULT,
        )
        .unwrap();
    started.await.unwrap();
    let executed = Arc::new(AtomicUsize::new(0));
    let count = executed.clone();
    let dropped = Arc::new(AtomicUsize::new(0));
    let probe = WorkerDropProbe {
        thread: crate::ExecutorThread::Blocking,
        id: deployment.id(),
        dropped: dropped.clone(),
        panic: false,
    };
    let queued = context
        .submit_blocking(
            move || {
                let _probe = probe;
                count.fetch_add(1, Ordering::SeqCst);
            },
            PoolId::DEFAULT,
        )
        .unwrap();
    deployment.begin_stop();
    release.send(()).unwrap();
    assert_eq!(first.await.unwrap(), 42);
    assert!(matches!(
        queued.await.map_err(VertxError::from),
        Err(VertxError::TaskCancelled)
    ));
    deployment.wait_stopped().await.unwrap();
    assert_eq!(executed.load(Ordering::SeqCst), 0);
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    vertx.close().await.unwrap();
}
