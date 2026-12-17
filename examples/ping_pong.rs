//! 先启动服务，再发一次请求。
//! cargo run --example ping_pong

use vertx_rs::{EventLoopContext, Result, Vertx, eventbus::RequestAddress};

const PING: RequestAddress<(), &'static str> = RequestAddress::new("ping");

async fn start_service(ctx: &EventLoopContext) -> Result<()> {
    let event_bus = ctx.vertx().event_bus();
    event_bus
        .consumer(&PING)?
        .register(|request| request.reply("pong"))?;
    Ok(())
}

async fn run(vertx: &Vertx) -> Result<()> {
    // start 返回时，服务已经可以接收请求。
    let service = vertx.deployer().start(start_service).await?;
    let reply = vertx.event_bus().request(&PING, ()).await?;
    assert_eq!(reply, "pong");
    println!("ping -> {reply}");
    service.stop().await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
