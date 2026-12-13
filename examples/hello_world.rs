//! 在 EventLoop 上生成一句问候，交给应用打印。
//! cargo run --example hello_world

use vertx_rs::{Result, VertxRuntime};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::try_new()?;
    // 闭包结束后，run 会等待实例关闭。
    runtime
        .run(async |vertx| {
            let greeting = vertx.spawn(async { "Hello, Vertx!" })?;
            println!("{}", greeting.await?);
            Ok(())
        })
        .await
}
