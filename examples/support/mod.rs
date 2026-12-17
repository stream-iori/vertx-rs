//! 综合示例共用的日志、超时和实例清理。
#[allow(dead_code, reason = "shared by examples that collect batches")]
pub mod batch;

use std::time::Duration;
use vertx_rs::{Result, Vertx, VertxError};

// 持有 guard 直到实例关闭，避免标准错误的慢写入阻塞 EventLoop。
pub fn init_tracing() -> tracing_appender::non_blocking::WorkerGuard {
    let (writer, guard) = tracing_appender::non_blocking(std::io::stderr());
    let filter =
        tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into());
    let builder = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(writer);
    if std::env::var("LOG_FORMAT").as_deref() == Ok("json") {
        builder.json().init();
    } else {
        builder.init();
    }
    guard
}

#[allow(dead_code, reason = "graceful_shutdown manages its own cleanup")]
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
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!(snapshot.active_deployments, 0);
    assert_eq!(snapshot.active_tasks, 0);
    assert_eq!(snapshot.ready_tasks, 0);
    assert_eq!(snapshot.active_consumers, 0);
    assert_eq!(snapshot.waiting_replies, 0);
    assert_eq!(
        snapshot.queued_messages + snapshot.reserved_slots + snapshot.waiting_senders,
        0
    );
    assert_eq!(
        snapshot.running_blocking_tasks + snapshot.waiting_blocking_tasks,
        0
    );
}
