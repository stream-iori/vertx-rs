//! 同时启动两个服务，在第二个服务仍未启动完成时观察第一个故障。
//! cargo run --example service_group
use futures::{FutureExt, StreamExt, stream::FuturesUnordered};
use std::{future::pending, sync::Arc};
use tokio::sync::oneshot;
use vertx_rs::{
    Result, VertxError, VertxRuntime,
    deployment::{Deployment, ServiceExit, ServiceExitReason},
};

async fn observe(start: impl Future<Output = Result<Deployment>>) -> Result<Arc<ServiceExit>> {
    let deployment = start.await?;
    deployment.wait_service_ready().await?;
    deployment.wait_service_exit().await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::try_new()?;
    runtime
        .run(async |vertx| {
            let (signal, starting) = oneshot::channel();
            let first = vertx.deployer().name("scheduler").start(async move |ctx| {
                ctx.spawn_critical("scan", move |ready| async move {
                    ready.mark_ready()?;
                    starting.await.map_err(|_| VertxError::TaskCancelled)?;
                    Err(VertxError::Other("scan failed".into()))
                })?;
                Ok(())
            });
            let second = vertx.deployer().name("monitor").start(async move |_| {
                let _ = signal.send(());
                pending().await
            });

            let mut services = FuturesUnordered::new();
            services.push(observe(first).left_future());
            services.push(observe(second).right_future());
            // 首个任务可能在应用观察就绪前已经失败。
            let exit = match services.next().await.unwrap() {
                Ok(exit) | Err(VertxError::ServiceFailed(exit)) => exit,
                Err(error) => return Err(error),
            };
            assert!(matches!(exit.reason, ServiceExitReason::Failed(_)));
            println!(
                "{}/{} exited",
                exit.deployment_name,
                exit.task_name.as_deref().unwrap()
            );
            // 应用决定退出。释放尚未完成的部署等待，runtime.run 负责关闭实例。
            Ok(())
        })
        .await
}
