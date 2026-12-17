//! 在 EventLoop 上生成一句问候，交给应用打印。
//! cargo run --example hello_world

use vertx_rs::{Result, Vertx};

async fn run(vertx: &Vertx) -> Result<()> {
    let greeting = vertx.spawn(async { "Hello, Vertx!" })?;
    println!("{}", greeting.await?);
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
