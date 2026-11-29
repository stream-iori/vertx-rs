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

struct Config {
    fail_at: usize,
}
struct Instance {
    index: usize,
    fail: bool,
    stopped: Arc<Mutex<Vec<(usize, DeploymentId)>>>,
}
impl Verticle for Instance {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let mut inbox = vertx.event_bus().consumer(&BATCH)?;
        vertx.spawn_local(async move {
            while inbox.recv().await?.is_some() {}
            Ok(())
        })?;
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
async fn run(vx: &Vertx) -> Result<()> {
    let created = Arc::new(AtomicUsize::new(0));
    let stopped = Arc::new(Mutex::new(Vec::new()));
    let (count, stops) = (created.clone(), stopped.clone());
    let result = vx
        .deploy_with(
            move |config| {
                let index = count.fetch_add(1, Ordering::SeqCst);
                Instance {
                    index,
                    fail: index == config.fail_at,
                    stopped: stops.clone(),
                }
            },
            DeploymentOptions::new()
                .instances(NonZeroUsize::new(3).unwrap())
                .config(Config { fail_at: 1 }),
        )
        .await;
    let error = result.expect_err("second instance must fail");
    let VertxError::DeploymentFailed { cause, rollback } = &error else {
        return Err(error);
    };
    assert!(
        matches!(cause.as_ref(), VertxError::StartFailed(message) if message.contains("instance 1"))
    );
    assert!(std::error::Error::source(&error).is_some());
    assert_eq!(created.load(Ordering::SeqCst), 2);
    let mut stopped = stopped.lock().unwrap().clone();
    stopped.sort_unstable_by_key(|(index, _)| *index);
    let [(0, first_id), (1, _)] = stopped.as_slice() else {
        panic!("expected both members to stop, got {stopped:?}");
    };
    assert!(matches!(
        rollback.as_slice(),
        [VertxError::DeploymentCleanupFailed { deployment_id, cause }]
            if deployment_id == first_id
                && matches!(cause.as_ref(), VertxError::Other(message) if message == "example cleanup failed")
    ));
    assert!(matches!(
        vx.event_bus().try_send(&BATCH, ()),
        Err(VertxError::NoConsumer(_))
    ));
    println!("startup failed as expected; cleanup error from {first_id}; both routes removed");
    Ok(())
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()?;
    let outcome = support::bounded(run(&vx)).await;
    support::finish(&vx, outcome).await
}
