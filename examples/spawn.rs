//! 等待一个任务的返回值，主动取消另一个任务。
//! cargo run --example spawn

use std::future::pending;
use vertx_rs::{Result, Vertx, task::JoinError};

async fn run(vertx: &Vertx) -> Result<()> {
    let task = vertx.spawn(async { 21 * 2 })?;
    let answer = task.await?;
    assert_eq!(answer, 42);
    println!("任务返回 {answer}");

    // 丢弃句柄只会放弃等待。abort 发出取消请求，await 确认任务结束。
    let waiting = vertx.spawn(pending::<()>())?;
    waiting.abort();
    assert!(matches!(waiting.await, Err(JoinError::Cancelled)));
    println!("第二个任务已取消");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
