//! 应用线程通过 ContextHandle 把回调送回原部署，部署停止后不能再提交。
//! cargo run --example context_handle

use std::thread;
use tokio::sync::oneshot;
use vertx_rs::{Result, VertxError, VertxRuntime, diagnostics::ExecutionInfo};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::try_new()?;
    runtime
        .run(async |vertx| {
            let (send, receive) = oneshot::channel();
            let deployment = vertx
                .deployer()
                .start(async move |ctx| {
                    // EventLoopContext 留在本线程，把可跨线程的句柄交给应用。
                    send.send((ctx.handle(), thread::current().id()))
                        .map_err(|_| VertxError::Other("应用已退出".into()))
                })
                .await?;

            let (context_handle, home) = receive.await.expect("部署启动时已发送 Context 句柄");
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
        })
        .await
}
