//! 应用 → Greeter → Uppercase。两个部署在同一个 EventLoop 上互相请求。
//! cargo run --example verticle_to_verticle
mod support;

use vertx_rs::{Result, Verticle, Vertx, VertxRuntime, eventbus::RequestAddress};

const GREET: RequestAddress<String, String> = RequestAddress::new("greet");
const UPPERCASE: RequestAddress<String, String> = RequestAddress::new("uppercase");

struct Uppercase;

impl Verticle for Uppercase {
    async fn start(&mut self, vertx: &vertx_rs::LocalContext) -> Result<()> {
        vertx.respond(&UPPERCASE, |s| async move { s.to_uppercase() })?;
        Ok(())
    }
}

struct Greeter;

impl Verticle for Greeter {
    async fn start(&mut self, vertx: &vertx_rs::LocalContext) -> Result<()> {
        let bus = vertx.event_bus();
        vertx.request_consumer(&GREET)?.handler(move |request| {
            let bus = bus.clone();
            async move {
                // 等待回复时让出 EventLoop，Uppercase 可以继续处理。
                let (name, _, reply) = request.into_parts();

                let uppercase = bus.request(&UPPERCASE, name.trim().to_owned()).await?;
                support::ignore_late_reply(reply.reply(format!("Hello, {uppercase}!")))
            }
        })?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    vertx.deploy(Uppercase).await?;

    vertx.deploy(Greeter).await?;
    let bus = vertx.event_bus();

    let greeting = bus.request(&GREET, "  vertx  ".to_owned()).await?;
    assert_eq!(greeting, "Hello, VERTX!");
    println!("{greeting}");
    Ok(())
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
