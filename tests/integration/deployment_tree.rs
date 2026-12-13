//! Ownership of direct child deployments and multi-instance batches.

use super::support::{local, runtime};
use rstest::rstest;
use std::cell::Cell;
use std::rc::Rc;
use std::thread::ThreadId;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use vertx_rs::{
    Result, Verticle, VertxError, VertxRuntime, WorkerVerticle, deployment::Deployment,
    diagnostics::ExecutionInfo, diagnostics::ThreadingModel,
};

#[tokio::test]
async fn parent_stop_waits_for_direct_children_and_keeps_thread_affinity() {
    type Events = mpsc::UnboundedSender<&'static str>;

    struct WorkerChild {
        root: Deployment,
        events: Events,
    }
    impl WorkerVerticle for WorkerChild {
        async fn start(&mut self, _ctx: &vertx_rs::WorkerContext) -> Result<()> {
            assert_eq!(
                ExecutionInfo::current().unwrap().threading_model,
                ThreadingModel::Worker
            );
            assert!(matches!(
                self.root.wait_stopped().await,
                Err(VertxError::WouldDeadlock)
            ));
            Ok(())
        }
    }
    impl Drop for WorkerChild {
        fn drop(&mut self) {
            assert_eq!(
                ExecutionInfo::current().unwrap().threading_model,
                ThreadingModel::Worker
            );
            self.events.send("worker dropped").unwrap();
        }
    }

    struct Child {
        state: Rc<Cell<u32>>,
        thread: ThreadId,
        events: Events,
    }
    impl Verticle for Child {
        async fn start(&mut self, _ctx: &vertx_rs::EventLoopContext) -> Result<()> {
            assert_eq!(std::thread::current().id(), self.thread);
            self.state.set(42);
            Ok(())
        }

        async fn stop(&mut self, _ctx: &vertx_rs::StopContext) -> Result<()> {
            assert_eq!(self.state.get(), 42);
            assert_eq!(std::thread::current().id(), self.thread);
            self.events.send("child stop").unwrap();
            Ok(())
        }
    }
    impl Drop for Child {
        fn drop(&mut self) {
            assert_eq!(std::thread::current().id(), self.thread);
            self.events.send("child dropped").unwrap();
        }
    }

    struct Parent(Events);
    impl Verticle for Parent {
        async fn start(&mut self, ctx: &vertx_rs::EventLoopContext) -> Result<()> {
            let events = self.0.clone();
            let root = ctx.deployment().unwrap();
            ctx.deploy_worker(WorkerChild { root, events }).await?;
            let events = self.0.clone();
            let thread = std::thread::current().id();
            ctx.deployer()
                .deploy_with_factory(move || Child {
                    state: Rc::new(Cell::new(0)),
                    thread,
                    events,
                })
                .await?;
            Ok(())
        }

        async fn stop(&mut self, _ctx: &vertx_rs::StopContext) -> Result<()> {
            self.0.send("parent stop").unwrap();
            Ok(())
        }
    }

    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let (events, mut observed) = mpsc::unbounded_channel();
    let root = tokio::time::timeout(Duration::from_secs(2), vertx.deploy(Parent(events)))
        .await
        .unwrap()
        .unwrap();
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!(snapshot.deployments.len(), 3);
    assert_eq!(
        snapshot
            .deployments
            .iter()
            .filter(|entry| entry.parent_id == Some(root.id()))
            .count(),
        2,
    );
    root.stop().await.unwrap();

    let mut child_events = Vec::new();
    let mut worker_dropped = false;
    for _ in 0..3 {
        match observed.try_recv().unwrap() {
            "worker dropped" => worker_dropped = true,
            event => child_events.push(event),
        }
    }
    assert!(worker_dropped);
    assert_eq!(child_events, ["child stop", "child dropped"]);
    assert_eq!(observed.try_recv().unwrap(), "parent stop");
    assert_eq!(vertx.diagnostics_snapshot().active_deployments, 0);
    runtime.close().await.unwrap();
}

#[rstest]
#[case::failed_start(false)]
#[case::cancelled_start(true)]
#[tokio::test]
async fn parent_start_rollback_stops_children(runtime: VertxRuntime, #[case] cancel: bool) {
    let vertx = runtime.vertx();
    let (ready, child) = oneshot::channel();
    let deployment = vertx.deploy(local(move |ctx| async move {
        let child = ctx.deploy(local(|_| async { Ok(()) })).await?;
        ready.send(child).unwrap();
        if cancel {
            std::future::pending::<()>().await;
        }
        Err(VertxError::DeploymentStartFailed(
            "parent start failed".into(),
        ))
    }));
    let parent = tokio::spawn(deployment);
    let child = child.await.unwrap();
    if cancel {
        parent.abort();
        assert!(parent.await.unwrap_err().is_cancelled());
    } else {
        assert!(
            matches!(parent.await.unwrap(), Err(VertxError::DeploymentStartFailed(reason)) if reason == "parent start failed")
        );
    }
    tokio::time::timeout(Duration::from_secs(2), child.wait_stopped())
        .await
        .unwrap()
        .unwrap();
    child.stop().await.unwrap();

    runtime.close().await.unwrap();
    assert_eq!(vertx.diagnostics_snapshot().active_deployments, 0);
}

#[tokio::test]
async fn instance_close_collects_child_cleanup_once() {
    let (runtime, mut reports) = super::support::reporting_runtime();
    let vertx = runtime.vertx();
    struct BadChild;
    impl Verticle for BadChild {
        async fn start(&mut self, _ctx: &vertx_rs::EventLoopContext) -> Result<()> {
            Ok(())
        }
        async fn stop(&mut self, _ctx: &vertx_rs::StopContext) -> Result<()> {
            Err(VertxError::Other("child cleanup failed".into()))
        }
    }

    let root = vertx
        .deploy(local(|ctx| async move {
            ctx.deploy(BadChild).await?;
            Ok(())
        }))
        .await
        .unwrap();
    let child = vertx
        .deployments()
        .into_iter()
        .find(|d| d.id() != root.id())
        .unwrap();
    let child_error = |error: &VertxError| {
        matches!(error,
        VertxError::DeploymentCleanupFailed {deployment_id, cause} if *deployment_id == child.id()
            && matches!(cause.as_ref(), VertxError::Other(reason) if reason == "child cleanup failed"))
    };
    assert!(
        matches!(runtime.close().await, Err(VertxError::CleanupFailed(errors))
        if matches!(errors.as_slice(), [VertxError::DeploymentCleanupFailed {deployment_id, cause}]
        if *deployment_id == root.id() && child_error(cause)))
    );
    assert!(child_error(&root.wait_stopped().await.unwrap_err()));
    let (info, error) = reports.try_recv().unwrap();
    assert_ne!(info.deployment_id, Some(root.id()));
    assert!(matches!(error, VertxError::Other(reason) if reason == "child cleanup failed"));
    assert!(matches!(
        reports.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    ));
}
