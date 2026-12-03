//! 部署组第二个成员启动失败，等待失败成员和前序成员清理。
//! cargo run --example deployment_rollback
//! 记录首个成员清理失败的 ID，并确认两个成员都已注销资源。
mod support;

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use vertx_rs::{
    DeploymentId, DeploymentOptions, MessageAddress, Result, Verticle, Vertx, VertxError,
};

const BATCH: MessageAddress<()> = MessageAddress::new("batch");
const PLANNED_INSTANCES: NonZeroUsize = NonZeroUsize::new(3).unwrap();

struct BatchConfig {
    fail_at: usize,
}
struct BatchMember {
    index: usize,
    fail: bool,
    stopped: Arc<Mutex<Vec<(usize, DeploymentId)>>>,
}

impl Verticle for BatchMember {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        vertx.event_bus().consumer(&BATCH)?.handler(|_| Ok(()))?;
        if self.fail {
            return Err(VertxError::StartFailed(format!(
                "instance {} rejected configuration",
                self.index
            )));
        }
        Ok(())
    }
    async fn stop(&mut self, vertx: &Vertx) -> Result<()> {
        let id = vertx
            .current_deployment()
            .expect("running stop callback")
            .id();
        self.stopped.lock().unwrap().push((self.index, id));
        if self.index == 0 {
            return Err(VertxError::Other("example cleanup failed".into()));
        }
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    let created = Arc::new(AtomicUsize::new(0));
    let stopped = Arc::new(Mutex::new(Vec::new()));
    let (count, stops) = (created.clone(), stopped.clone());
    let create_member = move |config: Arc<BatchConfig>| {
        let index = count.fetch_add(1, Ordering::SeqCst);
        BatchMember {
            index,
            fail: index == config.fail_at,
            stopped: stops.clone(),
        }
    };
    let options = DeploymentOptions::new()
        .instances(PLANNED_INSTANCES)
        .config(BatchConfig { fail_at: 1 });
    // let deployment = vertx.deploy_with(create_member, options);
    // let result = deployment.await;
    let result = vertx.deploy_with(create_member, options).await;
    assert_eq!(created.load(Ordering::SeqCst), 2);
    let mut stopped = stopped.lock().unwrap().clone();
    stopped.sort_unstable_by_key(|(index, _)| *index);
    let first_id = check_rollback(result.expect_err("second instance must fail"), &stopped)?;
    let bus = vertx.event_bus();
    // let sending = bus.send(&BATCH, ());
    // let send_result = sending.await;
    // assert!(matches!(send_result, Err(VertxError::NoConsumer(_))));
    assert!(matches!(
        bus.send(&BATCH, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    println!("startup failed as expected; cleanup error from {first_id}; both routes removed");
    Ok(())
}

fn check_rollback(error: VertxError, stopped: &[(usize, DeploymentId)]) -> Result<DeploymentId> {
    let VertxError::DeploymentFailed { cause, rollback } = &error else {
        return Err(error);
    };
    assert!(
        matches!(cause.as_ref(), VertxError::StartFailed(message) if message.contains("instance 1"))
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
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()?;
    // let scenario = run(&vertx);
    // let run_and_close = support::run_and_close(&vertx, scenario);
    // run_and_close.await
    support::run_and_close(&vertx, run(&vertx)).await
}
