//! 部署一个 Verticle，用 EventBus 发一次请求，收到 pong 后停止部署并关闭实例。
//! cargo run --example ping_pong
mod support;

use vertx_rs::{Result, Verticle, Vertx, VertxRuntime, eventbus::RequestAddress};

const PING: RequestAddress<(), &'static str> = RequestAddress::new("ping");

struct Pinger;

impl Verticle for Pinger {
    async fn start(&mut self, vertx: &vertx_rs::LocalContext) -> Result<()> {
        vertx.respond(&PING, |_| async { "pong" })?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    let group = vertx.deploy(Pinger).await?;
    // deploy 成功时，start 已完成，订阅已就绪。
    let bus = vertx.event_bus();
    let reply = bus.request(&PING, ()).await?;
    assert_eq!(reply, "pong");
    println!("ping -> {reply}");
    group.stop().await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let mut runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    support::run_and_close(&mut runtime, run).await
}
