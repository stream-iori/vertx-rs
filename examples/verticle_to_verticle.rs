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
        let mut inbox = bus.request_consumer(&UPPERCASE)?;
        vertx.spawn_local(async move {
            while let Some(request) = inbox.recv().await? {
                let response = request.body().to_uppercase();
                support::ignore_late_reply(request.reply(response))?;
            }
            Ok(())
        })?;
        Ok(())
    }
}

struct Greeter;

impl Verticle for Greeter {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let bus = vertx.event_bus();
        let mut inbox = bus.request_consumer(&GREET)?;
        vertx.spawn_local(async move {
            while let Some(request) = inbox.recv().await? {
                request
                    .processing()
                    .run(async {
                        // 等待回复时让出 EventLoop，Uppercase 可以继续处理。
                        let name = bus.request(&UPPERCASE, request.body().clone()).await?;
                        support::ignore_late_reply(request.reply(format!("Hello, {name}!")))
                    })
                    .await?;
            }
            Ok(())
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
    let outcome = support::bounded(run(&vertx)).await;
    support::finish(&vertx, outcome).await
}
