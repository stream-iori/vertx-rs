//! Task panic observation on both execution models.

use super::support::{capture, capture_worker, runtime};
use rstest::rstest;
use vertx_rs::{VertxError, VertxRuntime};

#[rstest]
#[case::event_loop(false)]
#[case::worker(true)]
#[tokio::test]
async fn task_handle_and_error_event_observe_the_same_failure(
    runtime: VertxRuntime,
    #[case] worker: bool,
) {
    let vx = runtime.vertx();
    let (deployment, execution) = if worker {
        capture_worker(vx).await
    } else {
        capture(vx).await
    };
    let mut events = runtime.take_error_events().unwrap();
    let task = deployment
        .context()
        .unwrap()
        .submit(async { panic!("task failed") })
        .unwrap();
    let id = task.id();
    assert!(
        matches!(task.await,Err(crate::task::JoinError::Panic(message)) if message=="task failed")
    );
    let event = events.try_recv().unwrap();
    assert_eq!(event.context_id, execution.context_id);
    assert_eq!(event.task_id, Some(id));
    assert_eq!(event.deployment_id, Some(deployment.id()));
    assert!(matches!(event.error,VertxError::Panic(message) if message=="task failed"));
    assert!(events.try_recv().is_err());
    runtime.close().await.unwrap();
}
