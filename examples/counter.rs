//! 每次请求加一个数，回复累加后的总数。
//! cargo run --example counter

use vertx_rs::eventbus::RequestAddress;
use vertx_rs::{EventLoopContext, Result, Verticle, Vertx};

const ADD: RequestAddress<u64, u64> = RequestAddress::new("add");

struct Counter;

impl Verticle for Counter {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let event_bus = ctx.vertx().event_bus();
        // 只在启动时初始化一次。后续请求由同一个回调依次处理。
        let mut total = 0;
        event_bus.consumer(&ADD)?.register(move |request| {
            total += request.body();
            request.reply(total)
        })?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    vertx.deploy(Counter).await?;

    let counter = vertx.event_bus().requester(&ADD);
    let first = counter.request(3).await?;
    let second = counter.request(4).await?;
    assert_eq!((first, second), (3, 7));
    println!("加 3 得 {first}，再加 4 得 {second}");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
