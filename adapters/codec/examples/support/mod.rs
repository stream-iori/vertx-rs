use std::time::Duration;
use vertx_rs::{Result, Vertx, VertxError};

pub async fn run_and_close(
    vertx: &Vertx,
    scenario: impl AsyncFnOnce(&Vertx) -> Result<()>,
) -> Result<()> {
    let limit = Duration::from_secs(5);
    let result = tokio::time::timeout(limit, scenario(vertx))
        .await
        .unwrap_or_else(|_| {
            Err(VertxError::Other(format!(
                "example timed out after {limit:?}"
            )))
        });
    let closed = vertx.close().await;
    match (result, closed) {
        (Err(cause), Err(cleanup)) => Err(VertxError::LifecycleFailed {
            cause: Box::new(cause),
            cleanup: vec![cleanup],
        }),
        (result, Ok(())) => {
            assert_closed(vertx);
            result
        }
        (Ok(()), Err(cleanup)) => Err(cleanup),
    }
}

pub fn ignore_late_reply(result: Result<()>) -> Result<()> {
    match result {
        Err(VertxError::ReplyClosed) => Ok(()),
        result => result,
    }
}

fn assert_closed(vertx: &Vertx) {
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!(snapshot.active_deployments, 0);
    assert_eq!(snapshot.active_tasks, 0);
    assert_eq!(snapshot.ready_tasks, 0);
    assert_eq!(snapshot.active_consumers, 0);
    assert_eq!(
        snapshot.queued_messages + snapshot.reserved_slots + snapshot.waiting_senders,
        0
    );
    assert_eq!(
        snapshot.running_blocking_tasks + snapshot.waiting_blocking_tasks,
        0
    );
}
