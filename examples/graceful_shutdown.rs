//! 业务通知应用关闭。第一次等待超时后，仍然可以等到清理完成。
//! cargo run --example graceful_shutdown

use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{EventLoopContext, Result, StopContext, Verticle, Vertx};

struct Service {
    shutdown: Option<oneshot::Sender<()>>,
    cleanup: oneshot::Receiver<()>,
}

impl Verticle for Service {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let shutdown = self.shutdown.take().expect("服务只启动一次");
        ctx.spawn(async move {
            // 业务只发通知，由外部应用负责关闭实例。
            let _ = shutdown.send(());
        })?;
        Ok(())
    }

    async fn stop(&mut self, _ctx: &StopContext) -> Result<()> {
        // 用通道模拟一项还没完成的清理工作。
        let _ = (&mut self.cleanup).await;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    let (shutdown, requested) = oneshot::channel();
    let (finish, cleanup) = oneshot::channel();
    vertx
        .deploy(Service {
            shutdown: Some(shutdown),
            cleanup,
        })
        .await?;

    requested.await.expect("业务任务已发出通知");
    vertx.begin_close()?;

    let limit = Duration::from_millis(50);
    let wait = tokio::time::timeout(limit, vertx.wait_closed()).await;
    assert!(wait.is_err());
    println!("等待超时，清理仍在继续");

    finish.send(()).expect("清理任务仍在等待");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    // begin_close 已经发起了关闭，close 会继续等待同一次清理。
    let closed = vertx.close().await;
    result.and(closed)?;
    println!("清理完成，全部执行器线程已退出");
    Ok(())
}
