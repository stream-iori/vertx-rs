//! 两个 Context 共用一条 EventLoop 线程。A 等待 B，恢复后仍是 A。
//! cargo run --example context_isolation

use std::thread::{self, ThreadId};
use vertx_rs::{
    ContextHandle, Result, Vertx,
    diagnostics::{ContextId, ExecutionInfo},
};

fn location() -> (ContextId, ThreadId) {
    let info = ExecutionInfo::current().expect("在受管任务内");
    (info.context_id, thread::current().id())
}

async fn visit(other: ContextHandle) -> Result<[(ContextId, ThreadId); 3]> {
    let before = location();
    let inside = other.spawn(async { location() })?.await?;
    Ok([before, inside, location()])
}

async fn run(vertx: &Vertx) -> Result<()> {
    let a = vertx.new_context()?;
    let b = vertx.new_context()?;
    let [before, inside, after] = a.spawn(visit(b))?.await??;

    println!("A {before:?} -> B {inside:?} -> A {after:?}");
    assert_eq!(before, after);
    assert_ne!(before.0, inside.0);
    assert_eq!(before.1, inside.1);
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::builder().event_loop_threads(1).build()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
