//! 同一个 EventLoop 上，两个回调用 Rc 共享一份列表。
//! cargo run --example local_state

use std::cell::RefCell;
use std::rc::Rc;
use vertx_rs::eventbus::RequestAddress;
use vertx_rs::{EventLoopContext, Result, Verticle, Vertx};

const ADD: RequestAddress<u32, ()> = RequestAddress::new("add");
const READ: RequestAddress<(), Vec<u32>> = RequestAddress::new("read");

struct ReadingList;

impl Verticle for ReadingList {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let event_bus = ctx.event_bus();
        let values = Rc::new(RefCell::new(Vec::new()));

        // 两个回调共用同一份列表。Rc::clone 只复制指针。
        let writer = Rc::clone(&values);
        event_bus.consumer(&ADD)?.register_local(move |request| {
            writer.borrow_mut().push(*request.body());
            request.reply(())
        })?;

        event_bus.consumer(&READ)?.register_local(move |request| {
            let snapshot = values.borrow().clone();
            request.reply(snapshot)
        })?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    vertx.deploy(ReadingList).await?;

    let event_bus = vertx.event_bus();
    event_bus.request(&ADD, 1).await?;
    event_bus.request(&ADD, 2).await?;
    let values = event_bus.request(&READ, ()).await?;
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
