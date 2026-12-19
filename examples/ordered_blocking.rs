//! 同一 Context 内，普通 blocking 允许并行，ordered 按提交顺序执行。
//! cargo run --example ordered_blocking

use std::sync::mpsc;
use std::time::Duration;
use vertx_rs::{ContextHandle, Result, Vertx};

async fn parallel(context_handle: &ContextHandle) -> Result<()> {
    // 第一个工作等第二个放行。等待只发生在 Worker，超时防止示例卡住。
    // 零容量通道需要两个工作同时在场，避免依赖调度先后。
    let (release, wait) = mpsc::sync_channel(0);
    let first = context_handle.spawn_blocking(move || wait.recv_timeout(Duration::from_secs(5)))?;
    let second = context_handle.spawn_blocking(move || release.send(()))?;
    second.await?.expect("第一个工作还在等待");
    first.await?.expect("第二个工作已放行");
    println!("并行提交，第二个工作可以唤醒第一个");
    Ok(())
}

async fn ordered(context_handle: &ContextHandle) -> Result<()> {
    // 在闭包内记录顺序，避免把等待句柄的顺序当成执行顺序。
    let (send, receive) = mpsc::channel();
    let mut jobs = Vec::new();
    for n in 1..=3 {
        let send = send.clone();
        jobs.push(context_handle.spawn_ordered_blocking(move || send.send(n))?);
    }
    for job in jobs {
        job.await?.expect("接收端仍在");
    }
    let order: Vec<_> = receive.try_iter().collect();
    assert_eq!(order, [1, 2, 3]);
    println!("保序提交，执行顺序 {order:?}");
    Ok(())
}

async fn run(vertx: &Vertx) -> Result<()> {
    let context_handle = vertx.new_context()?;
    parallel(&context_handle).await?;
    ordered(&context_handle).await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::builder().worker_threads(2).build()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
