//! Task panic observation on both execution models.

use super::support::{capture, capture_worker};
use rstest::rstest;
use tokio::sync::mpsc;
use vertx_rs::{VertxError, VertxRuntime, diagnostics::ExecutionInfo};

#[rstest]
#[case::event_loop(false)]
#[case::worker(true)]
#[tokio::test]
async fn task_handle_and_exception_handler_observe_the_same_failure(#[case] worker: bool) {
    let (tx, mut events) = mpsc::unbounded_channel();
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .exception_handler(move |event| {
            let error = event.error;
            tx.send((
                ExecutionInfo::current(),
                crate::context::current_task_id(),
                error.clone(),
            ))
            .unwrap();
        })
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let (deployment, execution) = if worker {
        capture_worker(vertx).await
    } else {
        capture(vertx).await
    };
    let task = deployment
        .context()
        .unwrap()
        .submit(async { panic!("task failed") })
        .unwrap();
    let id = task.id();
    assert!(
        matches!(task.await,Err(crate::task::JoinError::Panic(message)) if message=="task failed")
    );
    let (ctx, task, error) = events.try_recv().unwrap();
    assert_eq!(ctx, Some(execution));
    assert_eq!(task, Some(id));
    assert!(matches!(error, VertxError::Panic(message) if message == "task failed"));
    assert!(events.try_recv().is_err());
    runtime.close().await.unwrap();
}
