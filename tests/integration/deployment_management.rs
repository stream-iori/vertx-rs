use super::support::runtime;
use rstest::rstest;
use tokio::sync::oneshot;
use vertx_rs::{
    EventLoopContext, Result, StopContext, Verticle, VertxError, VertxRuntime, WorkerContext,
    WorkerVerticle, diagnostics::DiagnosticsOptions,
};

struct Service {
    name: String,
    started: Option<oneshot::Sender<vertx_rs::deployment::DeploymentId>>,
    ready: Option<oneshot::Receiver<()>>,
    cleanup: Option<oneshot::Receiver<()>>,
}

impl Verticle for Service {
    fn name(&self) -> &str {
        assert!(EventLoopContext::try_current().is_ok());
        &self.name
    }

    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let deployment = ctx.deployment().unwrap();
        assert_eq!(deployment.name(), self.name);
        self.name.clear();
        self.started.take().unwrap().send(deployment.id()).unwrap();
        self.ready.take().unwrap().await.unwrap();
        Ok(())
    }

    async fn stop(&mut self, _: &StopContext) -> Result<()> {
        self.cleanup.take().unwrap().await.unwrap();
        Ok(())
    }
}

#[rstest]
#[tokio::test]
async fn only_ready_deployments_are_manageable(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let (started, starting) = oneshot::channel();
    let (release, ready) = oneshot::channel();
    let (finish, cleanup) = oneshot::channel();
    let task = tokio::spawn(vertx.deploy(Service {
        name: "catalog".into(),
        started: Some(started),
        ready: Some(ready),
        cleanup: Some(cleanup),
    }));
    let id = starting.await.unwrap();
    assert!(vertx.deployment(id).is_none());
    assert!(vertx.deployments().is_empty());
    assert_eq!(vertx.diagnostics_snapshot().deployments[0].name, "catalog");
    release.send(()).unwrap();
    let deployment = task.await.unwrap().unwrap();
    assert_eq!(vertx.deployments()[0].id(), id);
    let found = vertx.deployment(id).unwrap();
    assert_eq!(found.name(), "catalog");
    found.begin_stop();
    assert!(vertx.deployments().is_empty());
    assert!(vertx.deployment(id).is_none());
    finish.send(()).unwrap();
    deployment.wait_stopped().await.unwrap();
    assert_eq!(found.name(), "catalog");
    assert!(vertx.diagnostics_snapshot().deployments.is_empty());
    runtime.close().await.unwrap();
}

struct Worker;

impl WorkerVerticle for Worker {
    fn name(&self) -> &str {
        assert!(WorkerContext::try_current().is_ok());
        "indexer"
    }

    async fn start(&mut self, _: &WorkerContext) -> Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn management_includes_children_in_id_order_without_diagnostics() {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(DiagnosticsOptions::default().with_enabled(false))
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let parent = vertx
        .deploy_with_start(async |ctx| {
            ctx.deploy_worker(Worker).await?;
            ctx.deploy_worker_with_start(|_| async { Ok(()) }).await?;
            Ok(())
        })
        .await
        .unwrap();
    let all = vertx.deployments();
    assert_eq!(
        all.iter().map(|d| d.name()).collect::<Vec<_>>(),
        ["event_loop_initializer", "indexer", "worker_initializer"]
    );
    assert!(vertx.diagnostics_snapshot().deployments.is_empty());
    vertx.deployment(all[1].id()).unwrap().stop().await.unwrap();
    assert_eq!(vertx.deployments().len(), 2);
    parent.stop().await.unwrap();
    assert!(vertx.deployments().is_empty());
    all[2].wait_stopped().await.unwrap();
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn name_panic_rolls_back_before_start(runtime: VertxRuntime) {
    struct Invalid;
    impl Verticle for Invalid {
        fn name(&self) -> &str {
            panic!("bad name")
        }
        async fn start(&mut self, _: &EventLoopContext) -> Result<()> {
            panic!("unexpected start")
        }
    }
    let vertx = runtime.vertx();
    assert!(
        matches!(vertx.deploy(Invalid).await, Err(VertxError::Panic(reason)) if reason == "bad name")
    );
    assert!(vertx.deployments().is_empty());
    assert!(vertx.diagnostics_snapshot().deployments.is_empty());
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn worker_initializer_cancellation_and_panic_remove_registration(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let (report, started) = oneshot::channel();
    let task = tokio::spawn(vertx.deploy_worker_with_start(move |ctx| async move {
        report.send(ctx.deployment().unwrap()).unwrap();
        std::future::pending().await
    }));
    let worker = started.await.unwrap();
    assert!(vertx.deployment(worker.id()).is_none());
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    worker.wait_stopped().await.unwrap();
    assert!(vertx.diagnostics_snapshot().deployments.is_empty());

    let failed = vertx
        .deploy_worker_with_start(|_| async { panic!("worker start") })
        .await;
    assert!(matches!(failed, Err(VertxError::Panic(reason)) if reason == "worker start"));
    assert!(vertx.deployments().is_empty());
    assert!(vertx.diagnostics_snapshot().deployments.is_empty());
    runtime.close().await.unwrap();
}
