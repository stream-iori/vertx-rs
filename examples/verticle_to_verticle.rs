//! 应用 → Greeter → Uppercase。两个部署在同一个 EventLoop 上互相请求。
//! cargo run --example verticle_to_verticle

use vertx_rs::{EventLoopContext, Result, Verticle, Vertx, eventbus::RequestAddress};

const GREET: RequestAddress<String, String> = RequestAddress::new("greet");
const UPPERCASE: RequestAddress<String, String> = RequestAddress::new("uppercase");

struct Uppercase;

impl Verticle for Uppercase {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        ctx.vertx()
            .event_bus()
            .respond(&UPPERCASE, |s| async move { s.to_uppercase() })?;
        Ok(())
    }
}

struct Greeter;

impl Verticle for Greeter {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let event_bus = ctx.vertx().event_bus();
        let requester = event_bus.clone();
        event_bus.on_request(&GREET, move |request| {
            let event_bus = requester.clone();
            async move {
                // 等待回复时让出 EventLoop，Uppercase 可以继续处理。
                let (name, reply_sender) = request.into_body_and_reply();
                let uppercase = event_bus
                    .request(&UPPERCASE, name.trim().to_owned())
                    .await?;
                reply_sender.send(format!("Hello, {uppercase}!"))
            }
        })?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    vertx.deploy(Uppercase).await?;
    vertx.deploy(Greeter).await?;
    let event_bus = vertx.event_bus();

    let greeting = event_bus.request(&GREET, "  vertx  ".to_owned()).await?;
    assert_eq!(greeting, "Hello, VERTX!");
    println!("{greeting}");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::builder().event_loop_threads(1).build()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
