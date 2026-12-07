//! 应用 → Greeter → Uppercase。两个部署在同一个 EventLoop 上互相请求。
//! cargo run --example verticle_to_verticle
mod support;

use vertx_rs::{LocalTransform, RequestAddress, Result, Verticle, Vertx};

const GREET: RequestAddress<String, String, TrimName, GreetingBytes> = RequestAddress::new("greet")
    .with_request_transform::<TrimName>()
    .with_reply_transform::<GreetingBytes>();

struct TrimName;

impl LocalTransform for TrimName {
    type Input = String;
    type Output = String;

    fn transform(mut name: String) -> Result<String> {
        name.truncate(name.trim_end().len());
        name.drain(..name.len() - name.trim_start().len());
        Ok(name)
    }
}

struct GreetingBytes;

impl LocalTransform for GreetingBytes {
    type Input = String;
    type Output = Vec<u8>;

    fn transform(greeting: String) -> Result<Vec<u8>> {
        Ok(greeting.into_bytes())
    }
}
const UPPERCASE: RequestAddress<String, String> = RequestAddress::new("uppercase");

struct Uppercase;

impl Verticle for Uppercase {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let bus = vertx.event_bus();
        bus.request_consumer(&UPPERCASE)?.handler(|request| {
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
        bus.request_consumer(&GREET)?.processor(
            move |request: vertx_rs::RequestMessage<_, _>| {
                let bus = bus.clone();
                async move {
                    // 等待回复时让出 EventLoop，Uppercase 可以继续处理。
                    let (name, _, reply) = request.into_parts();
                    // let request = bus.request(&UPPERCASE, name);
                    // let reply_result = request.await;
                    // let uppercase = reply_result?;
                    let uppercase = bus.request(&UPPERCASE, name).await?;
                    support::ignore_late_reply(reply.reply(format!("Hello, {uppercase}!")))
                }
            },
        )?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    // let uppercase_deployment = vertx.deploy(Uppercase);
    // let uppercase_result = uppercase_deployment.await;
    // uppercase_result?;
    vertx.deploy(Uppercase).await?;

    // let greeter_deployment = vertx.deploy(Greeter);
    // let greeter_result = greeter_deployment.await;
    // greeter_result?;
    vertx.deploy(Greeter).await?;
    let bus = vertx.event_bus();
    // let request = bus.request(&GREET, "  vertx  ".to_owned());
    // let reply_result = request.await;
    // let greeting = reply_result?;
    let greeting = bus.request(&GREET, "  vertx  ".to_owned()).await?;
    assert_eq!(greeting, b"Hello, VERTX!");
    println!("{}", String::from_utf8_lossy(&greeting));
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    // let scenario = run(&vertx);
    // let run_and_close = support::run_and_close(&vertx, scenario);
    // run_and_close.await
    support::run_and_close(&vertx, run(&vertx)).await
}
