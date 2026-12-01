//! 应用 → Greeter → Uppercase。两个部署在同一个 EventLoop 上互相请求。
//! cargo run --example verticle_to_verticle
mod support;

use vertx_rs::{RequestAddress, Result, Verticle, Vertx};

const GREET: RequestAddress<String, String> = RequestAddress::new("greet");
const UPPERCASE: RequestAddress<String, String> = RequestAddress::new("uppercase");

struct Uppercase;

impl Verticle for Uppercase {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let bus = vertx.event_bus();
        bus.consumer(&UPPERCASE)?.handler(async |request| {
            let response = request.body().to_uppercase();
            support::ignore_late_reply(request.reply(response))
        })?;
        Ok(())
    }
}

struct Greeter;

impl Verticle for Greeter {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let bus = vertx.event_bus();
        bus.consumer(&GREET)?.handler(move |request| {
            let bus = bus.clone();
            async move {
                // 等待回复时让出 EventLoop，Uppercase 可以继续处理。
                let (name, _, reply) = request.into_parts();
                let uppercase = bus.request(&UPPERCASE, name).await?;
                support::ignore_late_reply(reply.reply(format!("Hello, {uppercase}!")))
            }
        })?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    vertx.deploy(|| Uppercase).await?;
    vertx.deploy(|| Greeter).await?;
    let bus = vertx.event_bus();
    let greeting = bus.request(&GREET, "vertx".to_owned()).await?;
    assert_eq!(greeting, "Hello, VERTX!");
    println!("{greeting}");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    support::run_and_close(&vertx, run(&vertx)).await
}
