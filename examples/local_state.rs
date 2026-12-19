//! 同一个 EventLoop 上，任务和回调用 Rc 共享一份列表。
//! cargo run --example local_state

use std::cell::RefCell;
use std::rc::Rc;
use vertx_rs::eventbus::RequestAddress;
use vertx_rs::{EventLoopContext, Result, Verticle, Vertx};

const READ: RequestAddress<(), Vec<u32>> = RequestAddress::new("read");

struct ReadingList;

impl Verticle for ReadingList {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let values = Rc::new(RefCell::new(Vec::new()));
        let writer = Rc::clone(&values);
        let task = ctx.spawn(async move {
            writer.borrow_mut().push(1);
            // 上一行的可变借用已经结束，跨 await 保留的是 Rc。
            tokio::task::yield_now().await;
            writer.borrow_mut().push(2);
        })?;
        task.await?;

        // Rc 不能跨线程，所以在原 EventLoop 上注册本地回调。
        let event_bus = ctx.vertx().event_bus();
        event_bus.consumer(&READ)?.register_local(move |request| {
            let snapshot = values.borrow().clone();
            request.reply(snapshot)
        })?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    vertx.deploy(ReadingList).await?;
    let values = vertx.event_bus().request(&READ, ()).await?;
    assert_eq!(values, [1, 2]);
    println!("处理器读到 {values:?}");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
