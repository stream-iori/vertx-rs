//! 把同步调用交给 Worker，完成后回到原 EventLoop。
//! cargo run --example spawn_blocking

use std::{thread, time::Duration};
use vertx_rs::{
    EventLoopContext, Result, VertxRuntime,
    diagnostics::{ExecutionInfo, ExecutorThread},
};

fn here() -> ExecutionInfo {
    ExecutionInfo::current().expect("在受管任务内")
}

async fn run_job() -> Result<[ExecutionInfo; 3]> {
    let before = here();
    // vertx.spawn 要求 Send。提交后只保留句柄，EventLoopContext 不跨 await。
    let job = EventLoopContext::try_current()?.spawn_blocking(|| {
        // 模拟只有同步接口的库。只有这个闭包可以阻塞线程。
        thread::sleep(Duration::from_millis(10));
        here()
    })?;
    let during = job.await?;
    Ok([before, during, here()])
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::try_new()?;
    runtime
        .run(async |vertx| {
            let [before, during, after] = vertx.spawn(run_job())?.await??;
            assert_eq!(before, after);
            assert_eq!(before.context_id, during.context_id);
            assert_eq!(during.executor_thread, ExecutorThread::Worker);
            println!(
                "{}  {:?} -> {:?} -> {:?}",
                before.context_id,
                before.executor_thread,
                during.executor_thread,
                after.executor_thread
            );
            Ok(())
        })
        .await
}
