//! 部署组第二个成员启动失败，等待失败成员和前序成员清理。
//! cargo run --example deployment_rollback
//! 记录首个成员清理失败的 ID，并确认两个成员都已注销资源。
mod support;

use std::sync::{Arc, Mutex};
use vertx_rs::{DeploymentId, MessageAddress, Result, Verticle, Vertx, VertxError};

const BATCH: MessageAddress<()> = MessageAddress::new("batch");

struct BatchMember {
    index: usize,
    stopped: Arc<Mutex<Vec<(usize, DeploymentId)>>>,
}

impl Verticle for BatchMember {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        vertx.event_bus().consumer(&BATCH)?.handler(|_| Ok(()))?;
        if self.index == 1 {
            return Err(VertxError::StartFailed(format!(
                "instance {} failed to start",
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
    let stopped = Arc::new(Mutex::new(Vec::new()));
    let stops = stopped.clone();
    let result = vertx
        .deploy_many(3, move |index| {
            assert!(index < 2, "third instance must not be created");
            BatchMember {
                index,
                stopped: stops.clone(),
            }
        })
        .await;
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
