//! 应用 → Greeter → Uppercase。两个部署在同一个 EventLoop 上互相请求。
//! cargo run --example verticle_to_verticle

use vertx_rs::eventbus::{Request, RequestAddress, Requester};
use vertx_rs::{EventLoopContext, Result, Verticle, Vertx};

const GREET: RequestAddress<String, String> = RequestAddress::new("greet");
const UPPERCASE: RequestAddress<String, String> = RequestAddress::new("uppercase");

struct Uppercase;

impl Verticle for Uppercase {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let event_bus = ctx.vertx().event_bus();
        event_bus.consumer(&UPPERCASE)?.register(|request| {
            let uppercase = request.body().to_uppercase();
            request.reply(uppercase)
        })?;
        Ok(())
    }
}

struct Greeter;

impl Verticle for Greeter {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let event_bus = ctx.vertx().event_bus();
        let uppercase = event_bus.requester(&UPPERCASE);
        event_bus.consumer(&GREET)?.register(move |request| {
            // 每个请求各持有一个句柄。等待回复时，Greeter 也能接收下一条请求。
            greet(uppercase.clone(), request)
        })?;
        Ok(())
    }
}

async fn greet(
    uppercase: Requester<String, String>,
    request: Request<String, String>,
) -> Result<()> {
    let name = request.body().trim().to_owned();
    let name = uppercase.request(name).await?;
    request.reply(format!("Hello, {name}!"))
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
