//! Shared fixed pool, ordered admission and non-preemptible work.

use super::WorkerDropProbe;
use super::support::capture;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::oneshot;
use vertx_rs::{VertxError, VertxRuntime};

#[tokio::test]
async fn queued_blocking_operation_is_skipped_after_scope_cancellation() {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vx = runtime.vertx();
    let (deployment, _) = capture(vx).await;
    let (entered, started) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let vertx = vx.clone();
    let first = deployment
        .context()
        .unwrap()
        .spawn(async move {
            vertx
                .execute_blocking_with(
                    move || {
                        entered.send(()).ok();
                        wait.recv().unwrap();
                        Ok(42)
                    },
                    false,
                )
                .await
        })
        .unwrap();
    started.await.unwrap();
    let executed = Arc::new(AtomicUsize::new(0));
    let count = executed.clone();
    let dropped = Arc::new(AtomicUsize::new(0));
    let probe = WorkerDropProbe {
        id: deployment.id(),
        dropped: dropped.clone(),
        panic: false,
    };
    let (submitted, ready) = oneshot::channel();
    let vertx = vx.clone();
    let queued = deployment
        .context()
        .unwrap()
        .spawn(async move {
            let job = vertx.execute_blocking_with(
                move || {
                    let _probe = probe;
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                },
                false,
            );
            tokio::pin!(job);
            assert!(futures::poll!(&mut job).is_pending());
            submitted.send(()).unwrap();
            job.await
        })
        .unwrap();
    ready.await.unwrap();
    drop(deployment.stop());
    release.send(()).unwrap();
    assert_eq!(first.await.unwrap(), 42);
    assert!(matches!(
        queued.await,
        Err(VertxError::DeploymentTerminated(id)) if id == deployment.id()
    ));
    deployment.stopped().await.unwrap();
    assert_eq!(executed.load(Ordering::SeqCst), 0);
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    runtime.close().await.unwrap();
}
