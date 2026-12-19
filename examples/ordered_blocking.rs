//! 写入任务在同一个 Context 内按提交顺序执行。
//! cargo run --example ordered_blocking

use vertx_rs::runtime::BlockingPoolOptions;
use vertx_rs::{Result, Vertx};

async fn run(vertx: &Vertx) -> Result<()> {
    let ctx = vertx.new_context()?;
    let writer = ctx.blocking_executor("writer")?;

    // 先提交三个任务。同一个 Context 的任务由 writer 池按提交顺序执行。
    let first = writer.spawn(|| println!("写入 1"))?;
    let second = writer.spawn(|| println!("写入 2"))?;
    let third = writer.spawn(|| println!("写入 3"))?;

    // 等待任务全部完成后再关闭 Vertx。
    first.await?;
    second.await?;
    third.await?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    // 即使池里有两个线程，同一个 Context 提交的任务也会串行执行。
    let writer = BlockingPoolOptions::new(2, 8).with_ordered(true);
    let vertx = Vertx::builder().blocking_pool("writer", writer).build()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
