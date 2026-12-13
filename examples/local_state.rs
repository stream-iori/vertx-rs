//! 在同一 EventLoop 的任务和请求处理器之间共享 Rc<RefCell<_>>。
//! cargo run --example local_state

use std::{cell::RefCell, rc::Rc};
use vertx_rs::{Result, VertxRuntime, eventbus::RequestAddress};

const READ: RequestAddress<(), Vec<u32>> = RequestAddress::new("read");

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::try_new()?;
    runtime
        .run(async |vertx| {
            let event_bus = vertx.event_bus();
            vertx
                .deployer()
                .start(async move |ctx| {
                    // 进入 EventLoop 后再创建 !Send 状态。
                    let values = Rc::new(RefCell::new(Vec::new()));
                    let writer = Rc::clone(&values);
                    let task = ctx.spawn(async move {
                        writer.borrow_mut().push(1);
                        // 上一行的可变借用已经结束，跨 await 保留的是 Rc。
                        tokio::task::yield_now().await;
                        writer.borrow_mut().push(2);
                    })?;
                    task.await?;

                    event_bus.respond_local(&READ, move |_| {
                        let snapshot = values.borrow().clone();
                        async move { snapshot }
                    })?;
                    Ok(())
                })
                .await?;

            let values = vertx.event_bus().request(&READ, ()).await?;
            assert_eq!(values, [1, 2]);
            println!("处理器读到 {values:?}");
            Ok(())
        })
        .await
}
