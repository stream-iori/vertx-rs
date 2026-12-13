use std::time::Duration;
use vertx_rs::{Result, VertxError, VertxHandle, VertxRuntime};

pub async fn run_and_close(
    runtime: &mut VertxRuntime,
    scenario: impl for<'a> AsyncFnOnce(&'a VertxHandle) -> Result<()>,
) -> Result<()> {
    let limit = Duration::from_secs(5);
    runtime
        .run(async move |vx| {
            tokio::time::timeout(limit, scenario(vx))
                .await
                .unwrap_or_else(|_| {
                    Err(VertxError::Other(format!(
                        "example timed out after {limit:?}"
                    )))
                })
        })
        .await?;
    assert_closed(runtime.vertx_handle());
    Ok(())
}

pub fn ignore_late_reply(result: Result<()>) -> Result<()> {
    match result {
        Err(VertxError::ReplyClosed) => Ok(()),
        result => result,
    }
}

fn assert_closed(vx: &VertxHandle) {
    let snapshot = vx.diagnostics_snapshot();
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
