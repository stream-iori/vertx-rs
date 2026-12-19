//! 请求成功送达后，业务仍可能返回溢出错误。
//! cargo run --example typed_service

use vertx_rs::eventbus::RequestAddress;
use vertx_rs::{EventLoopContext, Result, Verticle, Vertx};

#[derive(Debug, PartialEq)]
struct Overflow;

type Answer = std::result::Result<u32, Overflow>;
const DOUBLE: RequestAddress<u32, Answer> = RequestAddress::new("double");

struct Double;

impl Verticle for Double {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let event_bus = ctx.vertx().event_bus();
        event_bus.consumer(&DOUBLE)?.register(|request| {
            let answer = request.body().checked_mul(2).ok_or(Overflow);
            request.reply(answer)
        })?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    vertx.deploy(Double).await?;

    // ? 处理路由、超时等请求错误。剩下的 Answer 由业务判断。
    let double = vertx.event_bus().requester(&DOUBLE);
    let normal = double.request(21).await?;
    let overflow = double.request(u32::MAX).await?;
    assert_eq!(normal, Ok(42));
    assert_eq!(overflow, Err(Overflow));
    println!("21 -> {normal:?}, u32::MAX -> {overflow:?}");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
