//! 部署一个服务，发送一次请求，收到 pong 后停止部署。
//! cargo run --example ping_pong

use vertx_rs::{Result, VertxRuntime, eventbus::RequestAddress};

const PING: RequestAddress<(), &'static str> = RequestAddress::new("ping");

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::try_new()?;
    runtime
        .run(async |vertx| {
            let event_bus = vertx.event_bus();
            let deployment = vertx
                .deployer()
                .start(async move |_| {
                    event_bus.respond(&PING, |_| async { "pong" })?;
                    Ok(())
                })
                .await?;

            // deployer().start 返回时，处理器已经就绪。
            let reply = vertx.event_bus().request(&PING, ()).await?;
            assert_eq!(reply, "pong");
            println!("ping -> {reply}");
            deployment.stop().await
        })
        .await
}
