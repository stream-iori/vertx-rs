//! Tokio 定时器唤醒任务后，检查 Context 和 OS 线程是否保持不变。
//! cargo run --example event_loop_affinity

use std::{
    thread::{self, ThreadId},
    time::Duration,
};
use vertx_rs::{
    Result, VertxRuntime,
    diagnostics::{ContextId, ExecutionInfo},
};

fn location() -> (ContextId, ThreadId) {
    let info = ExecutionInfo::current().expect("在受管任务内");
    (info.context_id, thread::current().id())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::builder().event_loop_threads(2).build()?;
    runtime
        .run(async |vx| {
            let task = vx.spawn(async {
                let before = location();
                tokio::time::sleep(Duration::from_millis(10)).await;
                (before, location())
            })?;

            let (before, after) = task.await?;
            println!("sleep 前 {before:?}\nsleep 后 {after:?}");
            assert_eq!(before, after);
            Ok(())
        })
        .await
}
