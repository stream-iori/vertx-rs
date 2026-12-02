//! 部署一个 Verticle，用 EventBus 发一次请求，收到 pong 后停止部署并关闭实例。
//! cargo run --example ping_pong
mod support;

use vertx_rs::{RequestAddress, Result, Verticle, Vertx};

const PING: RequestAddress<(), &'static str> = RequestAddress::new("ping");

struct Pinger;

impl Verticle for Pinger {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let bus = vertx.event_bus();
        // bus.consumer(&PING)?.handler(|request| support::ignore_late_reply(request.reply("pong")))?;
        let consumer = bus.consumer(&PING)?;
        consumer.handler(|request| support::ignore_late_reply(request.reply("pong")))?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    // let group = vertx.deploy(|| Pinger).await?;
    let deployment = vertx.deploy(|| Pinger);
    let deployment_result = deployment.await;
    let group = deployment_result?;
    // deploy 成功时，start 已完成，订阅已就绪。
    let bus = vertx.event_bus();
    // let reply = bus.request(&PING, ()).await?;
    let request = bus.request(&PING, ()); // 创建 Future。
    let reply_result = request.await; // 等到请求完成，得到 Result。
    let reply = reply_result?; // 取出回复，或把错误传给调用方。
    assert_eq!(reply, "pong");
    println!("ping -> {reply}");
    // group.stop().await
    let stopping = group.stop();
    stopping.await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    // support::run_and_close(&vertx, run(&vertx)).await
    let scenario = run(&vertx);
    let run_and_close = support::run_and_close(&vertx, scenario);
    run_and_close.await
}
