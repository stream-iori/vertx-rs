//! 第二个实例启动失败，第一个实例随之回滚。预期会打印错误日志。
//! cargo run --example deployment_rollback

mod support;

use vertx_rs::{
    EventLoopContext, Result, StopContext, Verticle, Vertx, VertxError, eventbus::MessageAddress,
};

const BATCH: MessageAddress<()> = MessageAddress::new("batch");

struct Member {
    index: usize,
}

impl Verticle for Member {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let event_bus = ctx.vertx().event_bus();
        event_bus.consumer(&BATCH)?.register(|_| Ok(()))?;
        if self.index == 1 {
            return Err(VertxError::DeploymentStartFailed(
                "第二个实例启动失败".into(),
            ));
        }
        Ok(())
    }

    async fn stop(&mut self, _ctx: &StopContext) -> Result<()> {
        if self.index == 0 {
            return Err(VertxError::Other("第一个实例清理失败".into()));
        }
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    let result = vertx
        .deployer()
        .deploy_many(2, |index| Member { index })
        .await;
    let error = result.expect_err("第二个实例会启动失败");
    let VertxError::BatchDeploymentFailed { cause, rollback } = error else {
        return Err(error);
    };
    println!("启动错误 {cause}");
    for error in &rollback {
        println!("回滚错误 {error}");
    }
    assert_eq!(rollback.len(), 1);

    // deploy_many 返回时已经完成回滚，两个实例的订阅都已注销。
    let delivery = vertx.event_bus().send(&BATCH, ()).await;
    assert!(matches!(delivery, Err(VertxError::NoConsumer(_))));
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let vertx = Vertx::try_new()?;
    support::run_and_close(&vertx, run).await
}
