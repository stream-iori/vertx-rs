//! 部署组第二个成员启动失败，等待失败成员和前序成员清理。
//! 预期出现错误日志，验证两名成员都已清理后正常退出。
//! cargo run --example deployment_rollback

mod support;

use std::sync::mpsc;
use vertx_rs::{
    EventLoopContext, Result, StopContext, Verticle, Vertx, VertxError, VertxRuntime,
    deployment::DeploymentId, eventbus::MessageAddress,
};

const BATCH: MessageAddress<()> = MessageAddress::new("batch");

struct BatchMember {
    index: usize,
    stopped: mpsc::Sender<(usize, DeploymentId)>,
}

impl Verticle for BatchMember {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        ctx.vertx().event_bus().on_message(&BATCH, |_| Ok(()))?;
        if self.index == 1 {
            return Err(VertxError::DeploymentStartFailed(format!(
                "instance {} failed to start",
                self.index
            )));
        }
        Ok(())
    }

    async fn stop(&mut self, ctx: &StopContext) -> Result<()> {
        let id = ctx.deployment_id();
        self.stopped
            .send((self.index, id))
            .map_err(|_| support::channel_closed("stop report"))?;
        if self.index == 0 {
            return Err(VertxError::Other("example cleanup failed".into()));
        }
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    let (stops, reports) = mpsc::channel();
    let result = vertx
        .deployer()
        .deploy_many(3, move |index| {
            assert!(index < 2, "third instance must not be created");
            BatchMember {
                index,
                stopped: stops.clone(),
            }
        })
        .await;
    // deployer().deploy_many 返回前已经等完回滚，直接取出所有停止记录。
    let mut stopped: Vec<_> = reports.try_iter().collect();
    stopped.sort_unstable_by_key(|(index, _)| *index);
    let first_id = check_rollback(result.expect_err("second instance must fail"), &stopped)?;
    let event_bus = vertx.event_bus();

    assert!(matches!(
        event_bus.send(&BATCH, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    println!("启动按预期失败，{first_id} 清理时报错，两个订阅均已注销");
    Ok(())
}

fn check_rollback(error: VertxError, stopped: &[(usize, DeploymentId)]) -> Result<DeploymentId> {
    let VertxError::BatchDeploymentFailed { cause, rollback } = &error else {
        return Err(error);
    };
    assert!(
        matches!(cause.as_ref(), VertxError::DeploymentStartFailed(message) if message.contains("instance 1"))
    );
    let [(0, first_id), (1, _)] = stopped else {
        panic!("expected both members to stop, got {stopped:?}");
    };
    assert!(matches!(
        rollback.as_slice(),
        [VertxError::DeploymentCleanupFailed { deployment_id, cause }]
            if deployment_id == first_id
                && matches!(cause.as_ref(), VertxError::Other(message) if message == "example cleanup failed")
    ));
    Ok(*first_id)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let mut runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()?;
    support::run_and_close(&mut runtime, run).await
}
