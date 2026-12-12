//! 自动回复携带业务 Result。外层 Result 报告路由和超时错误。
//! cargo run --example typed_service
mod support;

use vertx_rs::{RequestAddress, Result, Verticle, Vertx, VertxRuntime, eventbus::ConsumerOptions};

#[derive(Debug, PartialEq)]
struct Overflow;
type Answer = std::result::Result<u32, Overflow>;
const DOUBLE: RequestAddress<u32, Answer> = RequestAddress::new("double");

struct Calculator;

impl Verticle for Calculator {
    async fn start(&mut self, vx: &Vertx) -> Result<()> {
        let options = ConsumerOptions::new().with_max_in_flight(4);
        vx.event_bus()
            .respond_with(&DOUBLE, options, |n| async move {
                n.checked_mul(2).ok_or(Overflow)
            })?;
        Ok(())
    }
}

async fn run(vx: &Vertx) -> Result<()> {
    let group = vx.deploy(Calculator).await?;
    let bus = vx.event_bus();
    let (normal, overflow) =
        tokio::try_join!(bus.request(&DOUBLE, 21), bus.request(&DOUBLE, u32::MAX),)?;
    assert_eq!(normal, Ok(42));
    assert_eq!(overflow, Err(Overflow));
    group.stop().await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    support::run_and_close(&runtime, run(runtime.vertx())).await
}
