//! 写入任务在同一个 Context 内按提交顺序执行。
//! cargo run --example ordered_blocking

use std::sync::mpsc;
use vertx_rs::runtime::BlockingPoolOptions;
use vertx_rs::{Result, Vertx};

async fn run(vertx: &Vertx) -> Result<()> {
    let writer = vertx.blocking_pool("writer")?;
    let (send, receive) = mpsc::channel();

    // 先提交全部任务。通道记录闭包实际执行的顺序。
    let mut jobs = Vec::new();
    for number in 1..=3 {
        let send = send.clone();
        jobs.push(writer.spawn(move || send.send(number))?);
    }
    for job in jobs {
        job.await?.expect("接收端仍在");
    }

    let order: Vec<_> = receive.try_iter().collect();
    assert_eq!(order, [1, 2, 3]);
    println!("写入顺序 {order:?}");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let writer = BlockingPoolOptions::new(2, 8).with_ordered(true);
    let vertx = Vertx::builder().blocking_pool("writer", writer).build()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
