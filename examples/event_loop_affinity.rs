//! 查看启动时的 CPU 绑定，检查 Tokio 定时器唤醒前后的 Context 和 OS 线程。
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
        .run(async |vertx| {
            // Linux 默认自动绑核。其他平台也保证任务回到同一条 EventLoop 线程。
            for placement in vertx.diagnostics_snapshot().event_loop_affinities.iter() {
                println!(
                    "{} {:?} 绑核状态 {:?}，逻辑 CPU {:?}",
                    placement.event_loop_id,
                    placement.thread_id,
                    placement.status,
                    placement.bound_cpu
                );
            }
            let task = vertx.spawn(async {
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
