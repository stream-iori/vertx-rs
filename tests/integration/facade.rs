use super::support::{capture, local, report_on_thread_exit, vx};
use rstest::rstest;
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{
    DiagnosticsOptions, ExecutionInfo, ExecutorThread, Result, Vertx, VertxError, managed,
};

#[rstest]
#[tokio::test]
async fn managed_futures_require_an_owner_when_called(vx: Vertx) {
    assert!(managed::deployment().is_none());
    let Err(error) = managed::event_bus() else {
        panic!("managed event bus requires an owner");
    };
    assert!(matches!(error, VertxError::NoCurrentExecution));
    assert_eq!(error.kind(), "no_current_execution");
    assert!(matches!(
        managed::request_close(),
        Err(VertxError::NoCurrentExecution)
    ));

    let startup = managed::deploy(|| local(|| async { panic!("unexpected start") }));
    let blocking = managed::execute_blocking(|| -> Result<()> { panic!("unexpected blocking") });
    let sleep = managed::sleep(Duration::ZERO);
    vx.spawn(async move {
        assert!(matches!(startup.await, Err(VertxError::NoCurrentExecution)));
        assert!(matches!(
            blocking.await,
            Err(VertxError::NoCurrentExecution)
        ));
        assert!(matches!(sleep.await, Err(VertxError::NoCurrentExecution)));
        Ok(())
    })
    .unwrap()
    .await
    .unwrap();
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn blocking_future_uses_the_scope_where_it_was_created(vx: Vertx) {
    let other = super::support::vx();
    let (deployment, execution) = capture(&vx).await;
    let (poller, poll_execution) = capture(&other).await;
    let external = vx.execute_blocking(|| Ok(ExecutionInfo::current().unwrap()));
    let (root, from_deployment) = deployment
        .spawn(async move {
            let root = external.await?;
            let deferred = managed::execute_blocking(|| Ok(ExecutionInfo::current().unwrap()));
            Ok((root, deferred))
        })
        .unwrap()
        .await
        .unwrap();

    assert_eq!(root.deployment_id, None);
    assert_eq!(root.thread, ExecutorThread::Worker);
    let blocking = poller
        .spawn(async move {
            let blocking = from_deployment.await?;
            assert_eq!(ExecutionInfo::current(), Some(poll_execution));
            Ok(blocking)
        })
        .unwrap()
        .await
        .unwrap();
    assert_eq!(blocking.context_id, execution.context_id);
    assert_eq!(blocking.deployment_id, Some(deployment.id()));
    assert_eq!(blocking.threading_model, execution.threading_model);
    assert_eq!(blocking.thread, ExecutorThread::Worker);
    deployment.stop().await.unwrap();
    vx.close().await.unwrap();
    other.close().await.unwrap();
}

#[tokio::test]
async fn calls_to_another_instance_use_the_destination_lifetime() {
    let origin = vx();
    let target = vx();
    let other = target.clone();
    let (deployment, _) = capture(&origin).await;
    let origin_id = deployment.id();
    let (timer, info) = deployment
        .spawn(async move {
            assert_eq!(managed::deployment().unwrap().id(), origin_id);
            let received = other
                .spawn(async { Ok(ExecutionInfo::current().expect("destination execution")) })?
                .await?;
            Ok((other.timer(Duration::from_secs(60))?, received))
        })
        .unwrap()
        .await
        .unwrap();

    assert!(matches!(info.thread, ExecutorThread::EventLoop(_)));
    assert_eq!(info.deployment_id, None);
    origin.close().await.unwrap();
    assert!(!timer.is_cancelled());
    target.close().await.unwrap();
    assert!(timer.is_cancelled());
}

#[tokio::test]
async fn close_drains_instance_tasks_and_consumers_independently_of_deployments() {
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(DiagnosticsOptions {
            task_details: true,
            ..Default::default()
        })
        .build()
        .unwrap();
    let (deployment, _) = capture(&vx).await;
    let (ready, registered) = oneshot::channel();
    let task = vx
        .spawn(async move {
            let consumer = managed::event_bus()?.consumer::<u32>("instance")?;
            let info = ExecutionInfo::current().unwrap();
            ready.send((consumer, info)).ok();
            std::future::pending::<Result<()>>().await
        })
        .unwrap();
    let (mut consumer, info) = registered.await.unwrap();
    assert_eq!(info.deployment_id, None);
    let snapshot = vx.diagnostics();
    assert!(
        snapshot
            .tasks
            .iter()
            .any(|record| record.task_id == task.id()
                && record.context_id == info.context_id
                && record.deployment_id.is_none())
    );

    deployment.stop().await.unwrap();
    vx.event_bus().unwrap().try_send("instance", 42u32).unwrap();
    assert_eq!(consumer.recv().await.unwrap().unwrap().into_body(), 42);
    vx.close().await.unwrap();
    assert!(matches!(task.await, Err(VertxError::TaskCancelled)));
    assert!(matches!(
        consumer.recv().await,
        Err(VertxError::VertxClosed)
    ));
    let snapshot = vx.diagnostics();
    assert_eq!(snapshot.active_tasks, 0);
    assert_eq!(snapshot.active_consumers, 0);
    assert!(snapshot.threads.is_empty());
}

#[tokio::test]
async fn resources_from_current_do_not_keep_the_instance_alive() {
    struct Dropped(Option<oneshot::Sender<()>>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.take().unwrap().send(()).ok();
        }
    }

    let vx = vx();
    let (ready, started) = oneshot::channel();
    let (destroyed, observed) = oneshot::channel();
    let task = vx
        .spawn(async move {
            let _guard = Dropped(Some(destroyed));
            ready
                .send((
                    managed::event_bus()?,
                    managed::timer(Duration::from_secs(60))?,
                ))
                .ok();
            std::future::pending::<Result<()>>().await
        })
        .unwrap();
    let (bus, timer) = started.await.unwrap();

    let retained = vx.deploy(|| local(|| async { Ok(()) })).await.unwrap();
    let pending = vx.deploy(|| local(|| async { Ok(()) }));
    drop(vx);
    assert!(timer.is_cancelled());
    assert!(matches!(
        bus.consumer::<()>("closed"),
        Err(VertxError::VertxClosed)
    ));
    assert!(matches!(pending.await, Err(VertxError::VertxClosed)));
    tokio::time::timeout(Duration::from_secs(3), observed)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(task.await, Err(VertxError::TaskCancelled)));
    tokio::time::timeout(Duration::from_secs(3), retained.wait_stopped())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn retained_consumer_allows_event_loop_to_exit_after_last_owner_drops() {
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let (report, exited) = oneshot::channel();
    let mut consumer = vx
        .spawn(async move {
            report_on_thread_exit(report);
            managed::event_bus()?.consumer::<()>("retained")
        })
        .unwrap()
        .await
        .unwrap();

    drop(vx);
    tokio::time::timeout(Duration::from_secs(3), exited)
        .await
        .expect("retained Consumer held the EventLoop alive")
        .unwrap();
    assert!(matches!(
        consumer.recv().await,
        Err(VertxError::VertxClosed)
    ));
    assert!(consumer.recv().await.unwrap().is_none());
}
