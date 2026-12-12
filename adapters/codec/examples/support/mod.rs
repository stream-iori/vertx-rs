use std::time::Duration;
use vertx_rs::{Result, Vertx, VertxError, VertxRuntime};
#[allow(dead_code, reason = "graceful_shutdown manages its own cleanup")]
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
