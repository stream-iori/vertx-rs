//! 应用线程通过 ContextHandle 把回调送回原部署，部署停止后不能再提交。
//! cargo run --example context_handle

use std::thread;
use tokio::sync::mpsc;
use vertx_rs::diagnostics::ExecutionInfo;
use vertx_rs::{ContextHandle, EventLoopContext, Result, Verticle, Vertx, VertxError};

struct ReportContext {
    report: mpsc::Sender<(ContextHandle, thread::ThreadId)>,
}

impl Verticle for ReportContext {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        // EventLoopContext 留在本线程，把可跨线程的句柄交给应用。
        self.report
            .try_send((ctx.handle(), thread::current().id()))
            .map_err(|_| VertxError::other("应用已退出"))
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    let (send, mut receive) = mpsc::channel(1);
    let deployment = vertx.deploy(ReportContext { report: send }).await?;

    let (context_handle, home) = receive.recv().await.expect("部署启动时已发送 Context 句柄");
    assert_eq!(context_handle.deployment_id(), Some(deployment.id()));
    let caller = thread::current().id();
    let task = context_handle.spawn(async {
        let info = ExecutionInfo::current().expect("在回调内");
        (info.context_id, thread::current().id())
    })?;
    let (id, actual) = task.await?;
    assert_ne!(caller, home);
    assert_eq!((id, actual), (context_handle.id(), home));
    println!("应用线程 {caller:?} -> {id} 所在线程 {actual:?}");

    deployment.stop().await?;
    assert!(context_handle.is_stopping());
    assert!(matches!(
        context_handle.spawn(async {}),
        Err(VertxError::DeploymentUnavailable(_))
    ));
    println!("部署已停止，Context 句柄拒绝新任务");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
