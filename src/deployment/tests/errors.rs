//! Business errors, panic recovery, hooks and retained cleanup failures.

use super::support::{capture, capture_worker, runtime};
use rstest::rstest;
use tokio::sync::mpsc;
use vertx_rs::{ExecutionInfo, Result, VertxError, VertxRuntime};

#[rstest]
#[case::event_loop(false)]
#[case::worker(true)]
#[tokio::test]
async fn task_handle_and_deployment_hook_observe_the_same_failure(
    runtime: VertxRuntime,
    #[case] worker: bool,
) {
    let vx = runtime.vertx();
    let (deployment, execution) = if worker {
        capture_worker(vx).await
    } else {
        capture(vx).await
    };
    let (reports, mut received) = mpsc::unbounded_channel();
    deployment
        .set_exception_handler(move |error| {
            reports
                .send((ExecutionInfo::current().unwrap(), error.clone()))
                .unwrap();
        })
        .unwrap();

    let vertx = vx.clone();
    let task = deployment.context().unwrap()
        .spawn(async move {
            let business: Result<()> = vertx.execute_blocking_with(|| Err(VertxError::Other("blocking rejected input".into())), false).await;
            assert!(matches!(business, Err(VertxError::Other(message)) if message == "blocking rejected input"));
            let result: Result<()> = vertx.execute_blocking(|| panic!("blocking failed")).await;
            assert!(
                matches!(result, Err(VertxError::Panic(message)) if message == "blocking failed")
            );
            Err::<(), _>(VertxError::Other("task failed".into()))
        })
        .unwrap();
    assert!(matches!(task.await, Err(VertxError::Other(message)) if message == "task failed"));
    assert!(
        matches!(received.try_recv(), Ok((info, VertxError::Other(message)))
        if info == execution && message == "task failed")
    );
    assert!(matches!(
        received.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    runtime.close().await.unwrap();
}
