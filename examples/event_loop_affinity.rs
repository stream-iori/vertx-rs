//! 两个 Context 共用一条 EventLoop 线程，等待后各自回到原 Context。
//! cargo run --example event_loop_affinity

use std::{
    thread::{self, ThreadId},
    time::Duration,
};
use vertx_rs::{
    ContextHandle, Result, Vertx,
    diagnostics::{ContextId, ExecutionInfo},
};

fn location() -> (ContextId, ThreadId) {
    let info = ExecutionInfo::current().expect("在受管任务内");
    (info.context_id, thread::current().id())
}

async fn visit(other: ContextHandle) -> Result<()> {
    let before = location();
    let task = other.spawn(async {
        let home = location();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(location(), home);
        home
    })?;
    let inside = task.await?;
    let after = location();

    println!("A {before:?} -> B {inside:?} -> A {after:?}");
    assert_eq!(before, after);
    assert_ne!(before.0, inside.0); // 不同 Context
    assert_eq!(before.1, inside.1); // 同一线程
    Ok(())
}

async fn run(vertx: &Vertx) -> Result<()> {
    for placement in vertx.diagnostics_snapshot().event_loop_affinities.iter() {
        println!(
            "线程 {:?} 绑定的 CPU {:?}",
            placement.thread_id, placement.bound_cpu
        );
    }

    let a = vertx.new_context()?;
    let b = vertx.new_context()?;
    let task = a.spawn(visit(b))?;
    task.await?
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::builder().event_loop_threads(1).build()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
