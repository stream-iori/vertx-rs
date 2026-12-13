//! 同时启动两个服务，在第二个服务仍未启动完成时观察第一个故障。
//! cargo run --example service_group
use futures::{FutureExt, StreamExt, stream::FuturesUnordered};
use std::future::pending;
use tokio::sync::oneshot;
use vertx_rs::{
    Result, VertxError, VertxRuntime,
    deployment::{ServiceExitReason, ServiceStatus},
    eventbus::MessageAddress,
};

#[derive(Debug, PartialEq)]
enum Command {
    Initialize,
    Scan,
}

const COMMANDS: MessageAddress<Command> = MessageAddress::new("scheduler.commands");

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::try_new()?;
    runtime
        .run(async |vertx| {
            let (signal, starting) = oneshot::channel();
            let first = async move {
                let scheduler = vertx
                    .deployer()
                    .name("scheduler")
                    .start(async move |ctx| {
                        let mut commands = ctx.vertx().event_bus().subscribe(&COMMANDS)?;
                        ctx.spawn_critical("scan", move |ready| async move {
                            let init = commands.recv().await?.ok_or(VertxError::TaskCancelled)?;
                            assert_eq!(init.into_body(), Command::Initialize);
                            ready.mark_ready()?;
                            let scan = commands.recv().await?.ok_or(VertxError::TaskCancelled)?;
                            assert_eq!(scan.into_body(), Command::Scan);
                            starting.await.map_err(|_| VertxError::TaskCancelled)?;
                            Err(VertxError::Other("scan failed".into()))
                        })?;
                        Ok(())
                    })
                    .await?;
                // 部署完成时邮箱已经注册，任务仍在等初始化消息。
                assert!(matches!(
                    scheduler.service_status(),
                    Some(ServiceStatus::Waiting(_))
                ));
                vertx
                    .event_bus()
                    .send(&COMMANDS, Command::Initialize)
                    .await?;
                scheduler.wait_service_ready().await?;
                vertx.event_bus().send(&COMMANDS, Command::Scan).await?;
                scheduler.wait_service_exit().await
            };
            let second = async move {
                let monitor = vertx
                    .deployer()
                    .name("monitor")
                    .start(async move |_| {
                        // 只为模拟故障时序。第二个服务卡在启动时，第一个服务发生错误。
                        let _ = signal.send(());
                        pending().await
                    })
                    .await?;
                monitor.wait_service_ready().await?;
                monitor.wait_service_exit().await
            };

            let mut services = FuturesUnordered::new();
            services.push(first.left_future());
            services.push(second.right_future());
            // 统一处理等待就绪时和就绪后的服务故障。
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
            let failed = vertx.deployment(exit.deployment_id).unwrap();
            failed.stop().await?;
            // 应用决定退出。释放尚未完成的部署等待，runtime.run 负责关闭实例。
            Ok(())
        })
        .await
}
