//! 部署一个 Verticle，用 EventBus 发一次请求，收到 pong 后停止部署并关闭实例。
//! cargo run --example ping_pong
mod support;

use vertx_rs::{RequestAddress, Result, Verticle, Vertx};

const PING: RequestAddress<(), &'static str> = RequestAddress::new("ping");

struct Pinger;

impl Verticle for Pinger {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let bus = vertx.event_bus();
        let mut inbox = bus.consumer(&PING)?;
        // start 登记订阅并返回。消费循环交给部署管理。
        vertx.spawn_local(async move {
            while let Some(request) = inbox.recv().await? {
                // 调用方可能已超时。结束这条请求后继续接收。
                support::ignore_late_reply(request.reply("pong"))?;
            }
            Ok(())
        })?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    let group = vertx.deploy(|| Pinger).await?;
    // deploy 成功时，start 已完成，订阅已就绪。
    let bus = vertx.event_bus();
    let reply = bus.request(&PING, ()).await?;
    assert_eq!(reply, "pong");
    println!("ping -> {reply}");
    group.stop().await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    let outcome = support::bounded(run(&vertx)).await;
    support::finish(&vertx, outcome).await
}
