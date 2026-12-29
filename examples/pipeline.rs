//! 两个 Worker 分别计算 3² 和 4²，调用方把结果相加。
//! cargo run --example pipeline

use vertx_rs::eventbus::RequestAddress;
use vertx_rs::{Result, Vertx, WorkerContext, WorkerVerticle};

const SQUARE: RequestAddress<u32, u32> = RequestAddress::new("square");

async fn run(vertx: &Vertx) -> Result<()> {
    // 两个实例监听同一个地址，EventBus 轮流把请求交给它们。
    let group = vertx
        .deployment_builder()
        .deploy_many_workers(2, |index| Calculator { id: index + 1 })
        .await?;

    // 一起发出两个请求，等两份回复都到了再相加。
    let square = vertx.event_bus().requester(&SQUARE);
    let (a, b) = tokio::try_join!(square.request(3), square.request(4))?;
    let sum = a + b;
    assert_eq!(sum, 25);
    println!("3² + 4² = {a} + {b} = {sum}");

    group.stop().await
}

struct Calculator {
    id: usize,
}

impl WorkerVerticle for Calculator {
    async fn start(&mut self, ctx: &WorkerContext) -> Result<()> {
        // Worker 也用 register，回调和返回的 Future 都要满足 Send。
        let id = self.id;
        ctx.event_bus()
            .consumer(&SQUARE)?
            .register(move |request| {
                let number = *request.body();
                println!("实例 {id} 计算 {number} 的平方");
                request.reply(number * number)
            })?;
        Ok(())
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
