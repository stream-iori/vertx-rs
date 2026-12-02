//! Ownership of direct child deployments and multi-instance batches.

use super::support::{capture, local, vx, worker};
use rstest::rstest;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use vertx_rs::{
    Deployment, DeploymentOptions, ExecutionInfo, Result, ThreadingModel, Verticle, Vertx,
    VertxError,
};

#[rstest]
#[tokio::test]
async fn child_cannot_submit_deployments_even_when_polled_outside(vx: Vertx) {
    let (parent, _) = capture(&vx).await;
    let vertx = vx.clone();
    let group = parent
        .context()
        .unwrap()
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
        .context()
        .unwrap()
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
        .context()
        .unwrap()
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
        .context()
        .unwrap()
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
        .context()
        .unwrap()
        .spawn(async move { target.deploy(|| local(|_| async { Ok(()) })).await })
        .unwrap()
        .await
        .unwrap();
    parent.stop().await.unwrap();
    assert_eq!(other.diagnostics().deployments[0].parent_id, None);
    independent.members()[0]
        .context()
        .unwrap()
        .spawn(async { Ok(()) })
        .unwrap()
        .await
        .unwrap();
    vx.close().await.unwrap();
    other.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn stopping_parent_cancels_a_child_still_starting(vx: Vertx) {
    let (parent, _) = capture(&vx).await;
    let (entered, started) = oneshot::channel();
    let vertx = vx.clone();
    let pending = parent
        .context()
        .unwrap()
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
    child.stopped().await.unwrap();
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn worker_group_shares_config_and_rejects_member_waits(vx: Vertx) {
    let (parent, _) = capture(&vx).await;
    let (ready, mut members) = mpsc::unbounded_channel();
    let vertx = vx.clone();
    let group = parent
        .context()
        .unwrap()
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
        .context()
        .unwrap()
        .spawn(async move {
            assert!(matches!(
                copy.stopped().await,
                Err(VertxError::WouldDeadlock)
            ));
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
        .build()
        .unwrap();
    let (entering, mut stopping) = mpsc::unbounded_channel();
    let exit = Arc::new(tokio::sync::Semaphore::new(0));
    let gate = exit.clone();
    let group = vx
        .deploy_with(
            move |_| Member {
                entering: entering.clone(),
                exit: gate.clone(),
            },
            DeploymentOptions::new().instances(NonZeroUsize::new(2).unwrap()),
        )
        .await
        .unwrap();
    assert!(group.single_member().is_none());
    let member_ids: Vec<_> = group.members().iter().map(Deployment::id).collect();
    let stop = group.stop();
    for member in group.members() {
        assert!(
            matches!(member.context().and_then(|context| context.spawn(async { Ok(()) })),
            Err(VertxError::DeploymentTerminated(id)) if id == member.id())
        );
    }
    assert!(tokio::time::timeout(Duration::ZERO, stop).await.is_err());
    for _ in 0..2 {
        tokio::time::timeout(grace, stopping.recv())
            .await
            .unwrap()
            .unwrap();
    }
    exit.add_permits(2);
    let Err(VertxError::CleanupFailed(errors)) = group.stopped().await else {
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
