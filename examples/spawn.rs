//! 提交一个任务并读取结果，再取消另一个任务。
//! cargo run --example spawn

use std::future::pending;
use vertx_rs::task::JoinError;
use vertx_rs::{Result, Vertx};

async fn run(vertx: &Vertx) -> Result<()> {
    let greeting = vertx.spawn(async { "Hello, Vertx!" })?;
    println!("{}", greeting.await?);

    // pending 永远不会自己完成。abort 请求取消，await 确认任务已结束。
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
