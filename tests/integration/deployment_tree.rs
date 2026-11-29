//! Ownership of direct child deployments and multi-instance batches.

use super::support::{capture, local, vx, worker};
use rstest::rstest;
use std::cell::Cell;
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::ThreadId;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use vertx_rs::{
    Deployment, DeploymentOptions, ExecutionInfo, Result, ShutdownOptions, ThreadingModel,
    Verticle, Vertx, VertxError, WorkerVerticle,
};

#[tokio::test]
async fn parent_stop_waits_for_direct_children_and_keeps_thread_affinity() {
    type Events = mpsc::UnboundedSender<&'static str>;

    struct WorkerChild {
        root: Deployment,
        events: Events,
    }
    impl WorkerVerticle for WorkerChild {
        async fn start(&mut self, _vertx: &Vertx) -> Result<()> {
            assert_eq!(
                ExecutionInfo::current().unwrap().threading_model,
                ThreadingModel::Worker
            );
            assert!(matches!(
                self.root.stop().await,
                Err(VertxError::WouldDeadlock)
            ));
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
        async fn start(&mut self, _vertx: &Vertx) -> Result<()> {
            assert_eq!(std::thread::current().id(), self.thread);
            self.state.set(42);
            Ok(())
        }

        async fn stop(&mut self, _vertx: &Vertx) -> Result<()> {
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
        async fn start(&mut self, vertx: &Vertx) -> Result<()> {
            let events = self.0.clone();
            let root = vertx.current_deployment().unwrap();
            vertx
                .deploy_worker(move || WorkerChild { root, events })
                .await?;
            let events = self.0.clone();
            let thread = std::thread::current().id();
            vertx
                .deploy(move || Child {
                    state: Rc::new(Cell::new(0)),
                    thread,
                    events,
                })
                .await?;
            Ok(())
        }

        async fn stop(&mut self, _vertx: &Vertx) -> Result<()> {
            self.0.send("parent stop").unwrap();
            Ok(())
        }
    }

    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let (events, mut observed) = mpsc::unbounded_channel();
    let root = tokio::time::timeout(Duration::from_secs(2), vx.deploy(move || Parent(events)))
        .await
        .unwrap()
        .unwrap();
    let snapshot = vx.diagnostics();
    assert_eq!(snapshot.deployments.len(), 3);
    assert_eq!(
        snapshot
            .deployments
            .iter()
            .filter(|entry| entry.parent_id == Some(root.members()[0].id()))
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
    assert_eq!(vx.diagnostics().active_deployments, 0);
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn child_cannot_submit_deployments_even_when_polled_outside(vx: Vertx) {
    let (parent, _) = capture(&vx).await;
    let vertx = vx.clone();
    let group = parent
        .spawn(async move { vertx.deploy(|| local(|_| async { Ok(()) })).await })
        .unwrap()
        .await
        .unwrap();
    let child = group.single_member().unwrap();
    let child_id = child.id();
    let invoked = Arc::new(AtomicBool::new(false));
    let local_invoked = invoked.clone();
    let worker_invoked = invoked.clone();
    let vertx = vx.clone();
    let (local_pending, worker_pending, local_batch, worker_batch) = child
        .spawn(async move {
            let local_factory = move || {
                local_invoked.store(true, Ordering::Relaxed);
                local(|_| async { Ok(()) })
            };
            let worker_factory = move || {
                worker_invoked.store(true, Ordering::Relaxed);
                worker(|_| async { Ok(()) })
            };
            let batch = DeploymentOptions::new().instances(NonZeroUsize::new(2).unwrap());
            Ok((
                vertx.deploy(local_factory.clone()),
                vertx.deploy_worker(worker_factory.clone()),
                vertx.deploy_with(move |_| local_factory(), batch.clone()),
                vertx.deploy_worker_with(move |_| worker_factory(), batch),
            ))
        })
        .unwrap()
        .await
        .unwrap();

    for error in [
        local_pending.await.unwrap_err(),
        worker_pending.await.unwrap_err(),
    ] {
        assert!(matches!(error, VertxError::DeploymentDepthExceeded(id) if id == child_id));
    }
    for error in [
        local_batch.await.unwrap_err(),
        worker_batch.await.unwrap_err(),
    ] {
        assert!(
            matches!(error, VertxError::DeploymentFailed { cause, rollback }
                if matches!(*cause, VertxError::DeploymentDepthExceeded(id) if id == child_id)
                    && rollback.is_empty())
        );
    }
    assert!(!invoked.load(Ordering::Relaxed));
    assert_eq!(vx.diagnostics().active_deployments, 2);
    parent.stop().await.unwrap();
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn an_unpolled_deployment_keeps_its_parent_when_moved_outside(vx: Vertx) {
    let (parent, _) = capture(&vx).await;
    let vertx = vx.clone();
    let pending = parent
        .spawn(async move {
            Ok(vertx.deploy(|| local(|_| async { panic!("factory start after parent stopped") })))
        })
        .unwrap()
        .await
        .unwrap();
    parent.stop().await.unwrap();
    assert!(
        matches!(pending.await, Err(VertxError::DeploymentTerminated(id)) if id == parent.id())
    );
    assert_eq!(vx.diagnostics().active_deployments, 0);
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn a_child_can_deploy_a_root_on_a_different_instance(vx: Vertx) {
    let (parent, _) = capture(&vx).await;
    let vertx = vx.clone();
    let child = parent
        .spawn(async move { vertx.deploy(|| local(|_| async { Ok(()) })).await })
        .unwrap()
        .await
        .unwrap();
    let other = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let target = other.clone();
    let independent = child
        .single_member()
        .unwrap()
        .spawn(async move { target.deploy(|| local(|_| async { Ok(()) })).await })
        .unwrap()
        .await
        .unwrap();
    parent.stop().await.unwrap();
    assert_eq!(other.diagnostics().deployments[0].parent_id, None);
    independent.members()[0]
        .spawn(async { Ok(()) })
        .unwrap()
        .await
        .unwrap();
    vx.close().await.unwrap();
    other.close().await.unwrap();
}

#[rstest]
#[case::failed_start(false)]
#[case::cancelled_start(true)]
#[tokio::test]
async fn parent_start_rollback_stops_children(vx: Vertx, #[case] cancel: bool) {
    let (ready, child) = oneshot::channel();
    let deployment = vx.deploy(move || {
        local(move |vertx| async move {
            let child = vertx.deploy(|| local(|_| async { Ok(()) })).await?;
            ready.send(child).unwrap();
            if cancel {
                std::future::pending::<()>().await;
            }
            Err(VertxError::StartFailed("parent start failed".into()))
        })
    });
    let parent = tokio::spawn(deployment);
    let child = child.await.unwrap();
    if cancel {
        parent.abort();
        assert!(parent.await.unwrap_err().is_cancelled());
    } else {
        assert!(
            matches!(parent.await.unwrap(), Err(VertxError::StartFailed(reason)) if reason == "parent start failed")
        );
    }
    tokio::time::timeout(Duration::from_secs(2), child.wait_stopped())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        child.members()[0].spawn(async { Ok(()) }),
        Err(VertxError::DeploymentTerminated(_))
    ));
    vx.close().await.unwrap();
    assert_eq!(vx.diagnostics().active_deployments, 0);
}

#[rstest]
#[tokio::test]
async fn stopping_parent_cancels_a_child_still_starting(vx: Vertx) {
    let (parent, _) = capture(&vx).await;
    let (entered, started) = oneshot::channel();
    let vertx = vx.clone();
    let pending = parent
        .spawn(async move {
            Ok(vertx.deploy(move || {
                local(move |vertx| async move {
                    entered.send(vertx.current_deployment().unwrap()).unwrap();
                    std::future::pending::<Result<()>>().await
                })
            }))
        })
        .unwrap()
        .await
        .unwrap();
    let startup = tokio::spawn(pending);
    let child = started.await.unwrap();
    parent.stop().await.unwrap();
    assert!(
        matches!(startup.await.unwrap(), Err(VertxError::DeploymentTerminated(id)) if id == child.id())
    );
    child.wait_stopped().await.unwrap();
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn instance_close_collects_child_cleanup_once(vx: Vertx) {
    struct BadChild;
    impl Verticle for BadChild {
        async fn start(&mut self, _vertx: &Vertx) -> Result<()> {
            Ok(())
        }
        async fn stop(&mut self, _vertx: &Vertx) -> Result<()> {
            Err(VertxError::Other("child cleanup failed".into()))
        }
    }

    let (report, mut reports) = mpsc::unbounded_channel();
    vx.set_exception_handler(move |error| report.send(error.to_string()).unwrap())
        .unwrap();
    let root = vx
        .deploy(|| {
            local(|vertx| async move {
                vertx.deploy(|| BadChild).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    assert!(
        matches!(vx.close().await, Err(VertxError::CleanupFailed(errors))
        if matches!(errors.as_slice(), [VertxError::Other(reason)] if reason == "child cleanup failed"))
    );
    assert!(
        matches!(root.wait_stopped().await, Err(VertxError::Other(reason)) if reason == "child cleanup failed")
    );
    assert!(reports.try_recv().unwrap().contains("child cleanup failed"));
    assert!(matches!(
        reports.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    ));
}

#[rstest]
#[tokio::test]
async fn worker_group_shares_config_and_rejects_member_waits(vx: Vertx) {
    let (parent, _) = capture(&vx).await;
    let (ready, mut members) = mpsc::unbounded_channel();
    let vertx = vx.clone();
    let group = parent
        .spawn(async move {
            vertx
                .deploy_worker_with(
                    move |config: Arc<u32>| {
                        let ready = ready.clone();
                        worker(move |_| async move {
                            let execution = ExecutionInfo::current().unwrap();
                            ready.send((config, execution)).unwrap();
                            Ok(())
                        })
                    },
                    DeploymentOptions::new()
                        .instances(NonZeroUsize::new(2).unwrap())
                        .config(42),
                )
                .await
        })
        .unwrap()
        .await
        .unwrap();
    let (a, first) = members.try_recv().unwrap();
    let (b, second) = members.try_recv().unwrap();
    assert!(Arc::ptr_eq(&a, &b));
    assert_eq!(*a, 42);
    assert_eq!(first.threading_model, ThreadingModel::Worker);
    assert_eq!(second.threading_model, ThreadingModel::Worker);
    assert_ne!(first.context_id, second.context_id);
    assert_eq!(first.deployment_id, Some(group.members()[0].id()));
    for member in group.members() {
        assert!(vx.diagnostics().deployments.iter().any(|entry| {
            entry.deployment_id == member.id() && entry.parent_id == Some(parent.id())
        }));
    }
    let copy = group.clone();
    group.members()[1]
        .spawn(async move {
            assert!(matches!(copy.stop().await, Err(VertxError::WouldDeadlock)));
            Ok(())
        })
        .unwrap()
        .await
        .unwrap();
    group.stop().await.unwrap();
    parent.stop().await.unwrap();
    vx.close().await.unwrap();
}

#[tokio::test]
async fn group_stop_requests_all_members_and_can_be_awaited_after_timeout() {
    struct Member {
        entering: mpsc::UnboundedSender<()>,
        exit: Arc<tokio::sync::Semaphore>,
    }
    impl Verticle for Member {
        async fn start(&mut self, _vertx: &Vertx) -> Result<()> {
            Ok(())
        }
        async fn stop(&mut self, _vertx: &Vertx) -> Result<()> {
            self.entering.send(()).unwrap();
            self.exit.acquire().await.unwrap().forget();
            Err(VertxError::Other("member cleanup failed".into()))
        }
    }

    let grace = Duration::from_secs(1);
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .shutdown_options(ShutdownOptions {
            wait_timeout: grace,
            task_drain_grace: Duration::from_millis(500),
        })
        .build()
        .unwrap();
    let (entering, mut stopping) = mpsc::unbounded_channel();
    let exit = Arc::new(tokio::sync::Semaphore::new(0));
    let gate = exit.clone();
    let group = vx
        .run_on_context(move |vertx| async move {
            vertx
                .deploy_with(
                    move |_| Member {
                        entering: entering.clone(),
                        exit: gate.clone(),
                    },
                    DeploymentOptions::new().instances(NonZeroUsize::new(2).unwrap()),
                )
                .await
        })
        .unwrap()
        .await
        .unwrap();
    assert!(group.single_member().is_none());
    let member_ids: Vec<_> = group.members().iter().map(Deployment::id).collect();
    let stop = group.stop();
    tokio::pin!(stop);
    tokio::time::pause();
    assert!(futures::poll!(&mut stop).is_pending());
    tokio::time::advance(grace).await;
    assert!(matches!(stop.await, Err(VertxError::ShutdownTimeout(actual)) if actual == grace));
    tokio::time::resume();
    for _ in 0..2 {
        tokio::time::timeout(grace, stopping.recv())
            .await
            .unwrap()
            .unwrap();
    }
    exit.add_permits(2);
    let Err(VertxError::CleanupFailed(errors)) = group.wait_stopped().await else {
        panic!("expected both member failures");
    };
    assert_eq!(errors.len(), member_ids.len());
    for (error, member_id) in errors.into_iter().zip(member_ids) {
        assert!(matches!(
            error,
            VertxError::DeploymentCleanupFailed { deployment_id, cause }
                if deployment_id == member_id
                    && matches!(cause.as_ref(), VertxError::Other(message) if message == "member cleanup failed")
        ));
    }
    vx.close().await.unwrap();
}
