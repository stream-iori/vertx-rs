use std::time::Duration;
use vertx_rs::{Result, Vertx, VertxError, VertxRuntime};

pub async fn run_and_close(
    runtime: &mut VertxRuntime,
    scenario: impl for<'a> AsyncFnOnce(&'a Vertx) -> Result<()>,
) -> Result<()> {
    let limit = Duration::from_secs(5);
    runtime
        .run(async move |vx| {
            tokio::time::timeout(limit, scenario(vx))
                .await
                .unwrap_or(Err(VertxError::Timeout(limit)))
        })
        .await?;
    assert_closed(runtime.vertx());
    Ok(())
}

pub fn ignore_late_reply(result: Result<()>) -> Result<()> {
    match result {
        Err(VertxError::ReplyClosed) => Ok(()),
        result => result,
    }
}

fn assert_closed(vx: &Vertx) {
    let snapshot = vx.diagnostics();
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
