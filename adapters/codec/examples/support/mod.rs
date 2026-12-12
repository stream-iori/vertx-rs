use std::{future::Future, time::Duration};
use vertx_rs::{Result, Vertx, VertxError, VertxRuntime};
pub async fn run_and_close(
    runtime: &VertxRuntime,
    scenario: impl Future<Output = Result<()>>,
) -> Result<()> {
    let limit = Duration::from_secs(5);
    // let timed_scenario = tokio::time::timeout(limit, scenario);
    // let timeout_result = timed_scenario.await;
    // let outcome = timeout_result.unwrap_or(Err(VertxError::Timeout(limit)));
    let outcome = tokio::time::timeout(limit, scenario)
        .await
        .unwrap_or(Err(VertxError::Timeout(limit)));

    // let closing = runtime.close();
    // let close = closing.await;
    let close = runtime.close().await;
    match (outcome, close) {
        (Ok(()), Ok(())) => {
            assert_closed(runtime.vertx());
            Ok(())
        }
        (Ok(()), Err(error)) | (Err(error), Ok(())) => Err(error),
        (Err(cause), Err(cleanup)) => Err(VertxError::LifecycleFailed {
            cause: Box::new(cause),
            cleanup: vec![cleanup],
        }),
    }
}

#[allow(dead_code, reason = "shared by the request consumer examples")]
pub fn ignore_late_reply(result: Result<()>) -> Result<()> {
    match result {
        Err(VertxError::ReplyClosed) => Ok(()),
        result => result,
    }
}

#[allow(dead_code, reason = "used by examples with coordination channels")]
pub fn channel_closed(name: &str) -> VertxError {
    VertxError::Other(format!("{name} channel closed"))
}

fn assert_closed(vertx: &Vertx) {
    let snapshot = vertx.diagnostics();
    assert_eq!(snapshot.active_deployments, 0);
    assert_eq!(snapshot.active_tasks, 0);
    assert_eq!(snapshot.ready_tasks, 0);
    assert_eq!(snapshot.active_consumers, 0);
    assert_eq!(
        snapshot.queued_messages + snapshot.reserved_slots + snapshot.waiting_senders,
        0
    );
    assert_eq!(snapshot.blocking_running + snapshot.blocking_waiting, 0);
}
