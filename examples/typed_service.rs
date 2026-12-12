//! 自动回复携带业务 Result。外层 Result 报告路由和超时错误。
//! cargo run --example typed_service
mod support;

use vertx_rs::{
    Result, Verticle, Vertx, VertxRuntime, eventbus::ConsumerOptions, eventbus::RequestAddress,
};

#[derive(Debug, PartialEq)]
struct Overflow;
type Answer = std::result::Result<u32, Overflow>;
const DOUBLE: RequestAddress<u32, Answer> = RequestAddress::new("double");

struct Calculator;

impl Verticle for Calculator {
    async fn start(&mut self, vx: &vertx_rs::LocalContext) -> Result<()> {
        let options = ConsumerOptions::new().with_max_in_flight(4);
        vx.respond_with(&DOUBLE, options, |n| async move {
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
    let _log_guard = support::init_tracing();
    let mut runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    support::run_and_close(&mut runtime, run).await
}
