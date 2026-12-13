//! Ownership of direct child deployments and multi-instance batches.

use super::support::{capture, local, runtime, worker};
use rstest::rstest;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use vertx_rs::{
    Result, Verticle, VertxError, VertxRuntime, deployment::Deployment, diagnostics::ExecutionInfo,
    diagnostics::ThreadingModel,
};

#[rstest]
#[tokio::test]
async fn child_cannot_submit_deployments_even_when_polled_outside(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let (parent, _) = capture(vertx).await;

    let child = parent
        .context()
        .unwrap()
        .spawn(async move {
            let pending =
                crate::EventLoopContext::try_current()?.deploy(local(|_| async { Ok(()) }));
            pending.await
        })
        .unwrap()
        .await
        .unwrap();
    let child_id = child.id();
    let invoked = Arc::new(AtomicBool::new(false));
    let local_invoked = invoked.clone();
    let worker_invoked = invoked.clone();

    let (pending, local_pending, worker_pending, local_batch, worker_batch) = child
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
            Ok((
                crate::EventLoopContext::try_current()?
                    .deploy(local(|_| async { panic!("unexpected child start") })),
                crate::EventLoopContext::try_current()?
                    .deployer()
                    .deploy_with_factory(local_factory.clone()),
                crate::EventLoopContext::try_current()?
                    .deploy_worker(worker(|_| async { panic!("unexpected child start") })),
                crate::EventLoopContext::try_current()?
                    .deployer()
                    .deploy_many(2, move |_| local_factory()),
                crate::EventLoopContext::try_current()?
                    .deployer()
                    .deploy_workers(2, move |_| worker_factory()),
            ))
        })
        .unwrap()
        .await
        .unwrap();

    for error in [
        pending.await.unwrap_err(),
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
            matches!(error, VertxError::BatchDeploymentFailed { cause, rollback }
                if matches!(*cause, VertxError::DeploymentDepthExceeded(id) if id == child_id)
                    && rollback.is_empty())
        );
    }
    assert!(!invoked.load(Ordering::Relaxed));
    assert_eq!(vertx.diagnostics_snapshot().active_deployments, 2);
    parent.stop().await.unwrap();
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn an_unpolled_deployment_keeps_its_parent_when_moved_outside(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let (parent, _) = capture(vertx).await;

    let pending = parent
        .context()
        .unwrap()
        .spawn(async move {
            Ok(
                crate::EventLoopContext::try_current()?.deploy(local(|_| async {
                    panic!("child started after parent stopped")
                })),
            )
        })
        .unwrap()
        .await
        .unwrap();
    parent.stop().await.unwrap();
    assert!(
        matches!(pending.await, Err(VertxError::DeploymentUnavailable(id)) if id == parent.id())
    );
    assert_eq!(vertx.diagnostics_snapshot().active_deployments, 0);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn a_child_can_deploy_a_root_on_a_different_instance(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let (parent, _) = capture(vertx).await;

    let child = parent
        .context()
        .unwrap()
        .spawn(async move {
            let pending =
                crate::EventLoopContext::try_current()?.deploy(local(|_| async { Ok(()) }));
            pending.await
        })
        .unwrap()
        .await
        .unwrap();
    let other_runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let other = other_runtime.vertx().clone();
    let target = other.clone();
    let independent = child
        .context()
        .unwrap()
        .spawn(async move { target.deploy(local(|_| async { Ok(()) })).await })
        .unwrap()
        .await
        .unwrap();
    parent.stop().await.unwrap();
    assert_eq!(other.diagnostics_snapshot().deployments[0].parent_id, None);
    independent
        .context()
        .unwrap()
        .spawn(async { Ok(()) })
        .unwrap()
        .await
        .unwrap();
    runtime.close().await.unwrap();
    other_runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn stopping_parent_cancels_a_child_still_starting(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let (parent, _) = capture(vertx).await;
    let (entered, started) = oneshot::channel();

    let pending = parent
        .context()
        .unwrap()
        .spawn(async move {
            Ok(
                crate::EventLoopContext::try_current()?.deploy(local(move |ctx| async move {
                    entered.send(ctx.deployment().unwrap()).unwrap();
                    std::future::pending::<Result<()>>().await
                })),
            )
        })
        .unwrap()
        .await
        .unwrap();
    let startup = tokio::spawn(pending);
    let child = started.await.unwrap();
    parent.stop().await.unwrap();
    assert!(
        matches!(startup.await.unwrap(), Err(VertxError::DeploymentUnavailable(id)) if id == child.id())
    );
    child.wait_stopped().await.unwrap();
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn worker_group_shares_config_and_rejects_member_waits(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let (parent, _) = capture(vertx).await;
    let (ready, mut members) = mpsc::unbounded_channel();

    let config = Arc::new(42);
    let group = parent
        .context()
        .unwrap()
        .spawn(async move {
            let pending = crate::EventLoopContext::try_current()?
                .deployer()
                .deploy_workers(2, move |index| {
                    let config = config.clone();
                    let ready = ready.clone();
                    worker(move |_| async move {
                        let execution = ExecutionInfo::current().unwrap();
                        ready.send((index, config, execution)).unwrap();
                        Ok(())
                    })
                });
            pending.await
        })
        .unwrap()
        .await
        .unwrap();
    let (first_index, a, first) = members.try_recv().unwrap();
    let (second_index, b, second) = members.try_recv().unwrap();
    assert_eq!([first_index, second_index], [0, 1]);
    assert!(Arc::ptr_eq(&a, &b));
    assert_eq!(*a, 42);
    assert_eq!(first.threading_model, ThreadingModel::Worker);
    assert_eq!(second.threading_model, ThreadingModel::Worker);
    assert_ne!(first.context_id, second.context_id);
    assert_eq!(first.deployment_id, Some(group.members()[0].id()));
    for member in group.members() {
        assert!(
            vertx
                .diagnostics_snapshot()
                .deployments
                .iter()
                .any(|entry| {
                    entry.deployment_id == member.id() && entry.parent_id == Some(parent.id())
                })
        );
    }
    let copy = group.clone();
    group.members()[1]
        .context()
        .unwrap()
        .spawn(async move {
            assert!(matches!(
                copy.wait_stopped().await,
                Err(VertxError::WouldDeadlock)
            ));
            Ok(())
        })
        .unwrap()
        .await
        .unwrap();
    group.stop().await.unwrap();
    parent.stop().await.unwrap();
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn group_stop_requests_all_members_and_can_be_awaited_after_timeout() {
    struct Member {
        entering: mpsc::UnboundedSender<()>,
        exit: Arc<tokio::sync::Semaphore>,
    }
    impl Verticle for Member {
        async fn start(&mut self, _ctx: &vertx_rs::EventLoopContext) -> Result<()> {
            Ok(())
        }
        async fn stop(&mut self, _ctx: &vertx_rs::StopContext) -> Result<()> {
            self.entering.send(()).unwrap();
            self.exit.acquire().await.unwrap().forget();
            Err(VertxError::Other("member cleanup failed".into()))
        }
    }

    let grace = Duration::from_secs(1);
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let (entering, mut stopping) = mpsc::unbounded_channel();
    let exit = Arc::new(tokio::sync::Semaphore::new(0));
    let gate = exit.clone();
    let group = vertx
        .deployer()
        .deploy_many(2, move |_| Member {
            entering: entering.clone(),
            exit: gate.clone(),
        })
        .await
        .unwrap();
    assert!(group.len() > 1);
    let member_ids: Vec<_> = group.members().iter().map(Deployment::id).collect();
    group.begin_stop();
    let stop = group.wait_stopped();
    for member in group.members() {
        assert!(
            matches!(member.context().and_then(|context| context.spawn(async { Ok(()) })),
            Err(VertxError::DeploymentUnavailable(id)) if id == member.id())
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
    runtime.close().await.unwrap();
}
