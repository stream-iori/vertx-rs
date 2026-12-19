use super::support::{vertx, worker};
use rstest::rstest;
use tokio::sync::oneshot;
use vertx_rs::diagnostics::DiagnosticsOptions;
use vertx_rs::eventbus::RequestAddress;
use vertx_rs::{
    EventLoopContext, Result, StopContext, Verticle, Vertx, VertxError, WorkerContext,
    WorkerVerticle,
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
async fn only_ready_deployments_are_manageable(vertx: Vertx) {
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
    vertx.close().await.unwrap();
}

const LOOKUP: RequestAddress<(), u32> = RequestAddress::new("lookup");

struct Worker;

impl WorkerVerticle for Worker {
    fn name(&self) -> &str {
        assert!(WorkerContext::try_current().is_ok());
        "indexer"
    }

    async fn start(&mut self, ctx: &WorkerContext) -> Result<()> {
        ctx.vertx()
            .event_bus()
            .consumer(&LOOKUP)?
            .register(|request| request.reply(42))?;
        Ok(())
    }
}

#[tokio::test]
async fn management_includes_children_in_id_order_without_diagnostics() {
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(DiagnosticsOptions::default().with_enabled(false))
        .build()
        .unwrap();
    struct Parent;
    impl Verticle for Parent {
        async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
            ctx.deploy_worker(Worker).await?;
            ctx.deployment_builder()
                .name("backup")
                .deploy_worker(Worker)
                .await?;
            Ok(())
        }
    }
    let parent = vertx.deploy(Parent).await.unwrap();
    let all = vertx.deployments();
    assert_eq!(
        all.iter().map(|d| d.name()).collect::<Vec<_>>(),
        [std::any::type_name::<Parent>(), "indexer", "backup"]
    );
    assert!(vertx.diagnostics_snapshot().deployments.is_empty());
    vertx.deployment(all[1].id()).unwrap().stop().await.unwrap();
    assert_eq!(vertx.deployments().len(), 2);
    let bus = vertx.event_bus();
    assert_eq!(bus.request(&LOOKUP, ()).await.unwrap(), 42);
    parent.stop().await.unwrap();
    assert!(vertx.deployments().is_empty());
    all[2].wait_stopped().await.unwrap();
    assert!(matches!(
        bus.request(&LOOKUP, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn name_panic_rolls_back_before_start(vertx: Vertx) {
    struct Invalid;
    impl Verticle for Invalid {
        fn name(&self) -> &str {
            panic!("bad name")
        }
        async fn start(&mut self, _: &EventLoopContext) -> Result<()> {
            panic!("unexpected start")
        }
    }
    assert!(
        matches!(vertx.deploy(Invalid).await, Err(VertxError::Panic(reason)) if reason.message == "bad name")
    );
    assert!(vertx.deployments().is_empty());
    assert!(vertx.diagnostics_snapshot().deployments.is_empty());
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn worker_start_cancellation_and_panic_remove_registration(vertx: Vertx) {
    let (report, started) = oneshot::channel();
    let task = tokio::spawn(vertx.deploy_worker(worker(move |ctx| async move {
        report.send(ctx.deployment().unwrap()).unwrap();
        std::future::pending().await
    })));
    let deployment = started.await.unwrap();
    assert!(vertx.deployment(deployment.id()).is_none());
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    deployment.wait_stopped().await.unwrap();
    assert!(vertx.diagnostics_snapshot().deployments.is_empty());

    let failed = vertx
        .deploy_worker(worker(|_| async { panic!("worker start") }))
        .await;
    assert!(matches!(failed, Err(VertxError::Panic(reason)) if reason.message == "worker start"));
    assert!(vertx.deployments().is_empty());
    assert!(vertx.diagnostics_snapshot().deployments.is_empty());
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn explicit_names_override_hooks_and_keep_the_parent(vertx: Vertx) -> Result<()> {
    struct Named;
    impl Verticle for Named {
        fn name(&self) -> &str {
            panic!("explicit name must bypass the hook")
        }
        async fn start(&mut self, _: &EventLoopContext) -> Result<()> {
            Ok(())
        }
    }
    assert!(matches!(
        vertx.deployment_builder().name("  ").deploy(Named).await,
        Err(VertxError::InvalidOptions(_))
    ));
    let (send, builders) = oneshot::channel();
    let parent = vertx
        .deployment_builder()
        .name("parent")
        .deploy_worker(worker(move |ctx| async move {
            assert!(
                send.send((ctx.deployment_builder(), ctx.deployment_builder()))
                    .is_ok()
            );
            Ok(())
        }))
        .await?;
    let (batch, late) = builders.await.unwrap();
    let children = batch
        .name(format!("{}-child", parent.name()))
        .deploy_many(2, |_| Named)
        .await?;
    assert_eq!(children.len(), 2);
    assert_ne!(children.members()[0].id(), children.members()[1].id());
    assert!(children.iter().all(|child| child.name() == "parent-child"));
    parent.stop().await?;
    assert!(vertx.deployments().is_empty());
    assert!(
        matches!(late.deploy(Named).await, Err(VertxError::DeploymentUnavailable(id)) if id == parent.id())
    );
    vertx.close().await
}
