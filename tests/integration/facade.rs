use super::support::{call_on_context, capture, local, observe, report_on_thread_exit, vertx};
use rstest::rstest;
use std::future::pending;
use std::net::Ipv4Addr;
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{
    Result, Verticle, Vertx, VertxError, diagnostics::DiagnosticsOptions,
    diagnostics::ExecutionInfo, diagnostics::ExecutorThread, eventbus::MessageAddress,
};

#[rstest]
#[tokio::test]
async fn context_handle_returns_to_the_original_event_loop(vertx: Vertx) {
    let (owner, (context_handle, thread, root)) =
        super::support::start_local(&vertx, |ctx| async move {
            let root = ctx.vertx().spawn(async {
                let stop = {
                    let local = vertx_rs::EventLoopContext::try_current().unwrap();
                    assert!(local.deployment().is_none());
                    local.wait_for_stop_signal()
                };
                stop.await;
                42
            })?;
            let captured = ctx.handle();
            assert_eq!(captured.id(), ctx.id());
            assert_eq!(captured.deployment_id(), ctx.deployment_id());
            Ok((captured, std::thread::current().id(), root))
        })
        .await;
    let target = context_handle.clone();
    let task = std::thread::spawn(move || {
        assert!(vertx_rs::EventLoopContext::try_current().is_err());
        target
            .spawn(async move {
                tokio::task::yield_now().await;
                assert_eq!(std::thread::current().id(), thread);
                ExecutionInfo::current().unwrap()
            })
            .unwrap()
    })
    .join()
    .unwrap();
    let info = task.await.unwrap();
    assert_eq!(info.context_id, context_handle.id());
    assert_eq!(info.deployment_id, Some(owner.id()));
    owner.stop().await.unwrap();
    assert!(context_handle.spawn(async {}).is_err());
    assert!(!root.is_finished());
    vertx.close().await.unwrap();
    assert_eq!(root.await.unwrap(), 42);
}

#[rstest]
#[tokio::test]
async fn new_context_handle_outlives_the_creating_deployment(vertx: Vertx) {
    let (deployment, independent) = super::support::start_local(&vertx, |ctx| async move {
        let independent = ctx.vertx().new_context()?;
        assert_ne!(independent.id(), ctx.id());
        assert_eq!(independent.deployment_id(), None);
        Ok(independent)
    })
    .await;
    let context_handle = independent.clone();
    drop(independent);
    deployment.stop().await.unwrap();

    assert!(!context_handle.is_stopping());
    let task = context_handle
        .spawn(async { ExecutionInfo::current().unwrap() })
        .unwrap();
    let execution = task.await.unwrap();
    assert_eq!(execution.context_id, context_handle.id());
    assert_eq!(execution.deployment_id, None);

    vertx.close().await.unwrap();
    assert!(context_handle.is_stopping());
    assert!(matches!(
        context_handle.spawn(async {}),
        Err(VertxError::VertxClosed)
    ));
}

#[tokio::test]
async fn one_loop_keeps_timer_messages_and_io_live_while_the_worker_is_busy() {
    let vertx = Vertx::builder()
        .worker_threads(1)
        .event_loop_threads(1)
        .build()
        .unwrap();
    const ECHO: vertx_rs::eventbus::RequestAddress<u32, u32> =
        vertx_rs::eventbus::RequestAddress::new("progress");
    let (release, wait) = std::sync::mpsc::channel();
    let (tx, rx) = oneshot::channel();
    let (owner, (addr, heartbeat, accept, work)) =
        super::support::start_local(&vertx, move |ctx| async move {
            let thread = std::thread::current().id();
            let mut listener = ctx.listen_tcp((Ipv4Addr::LOCALHOST, 0).into()).await?;
            let addr = listener.local_addr();
            let accept = ctx.spawn(async move {
                let _peer = listener.accept().await.unwrap();
                assert_eq!(thread, std::thread::current().id());
            })?;
            ctx.vertx()
                .event_bus()
                .consumer(&ECHO)?
                .register(move |request| async move {
                    assert_eq!(thread, std::thread::current().id());
                    let value = request.body() + 1;
                    request.reply(value)
                })?;
            let job = ctx.spawn_blocking(move || {
                tx.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(5)).unwrap();
            })?;
            let work = ctx.spawn(job)?;
            let heartbeat = ctx.spawn(async move {
                rx.await.unwrap();
                tokio::time::sleep(Duration::from_millis(2)).await;
                assert_eq!(thread, std::thread::current().id());
            })?;
            Ok((addr, heartbeat, accept, work))
        })
        .await;
    tokio::time::timeout(Duration::from_secs(3), async {
        heartbeat.await.unwrap();
        assert_eq!(vertx.event_bus().request(&ECHO, 41).await.unwrap(), 42);
        let _client = tokio::net::TcpStream::connect(addr).await.unwrap();
        accept.await.unwrap();
        assert!(!work.is_finished());
    })
    .await
    .unwrap();
    release.send(()).unwrap();
    work.await.unwrap().unwrap();
    owner.stop().await.unwrap();
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn clones_share_the_instance_until_explicit_close(vertx: Vertx) {
    let deployment = vertx.deployer().start(async |_| Ok(())).await.unwrap();
    let handle = vertx.clone();
    drop(vertx);

    assert!(handle.deployment(deployment.id()).is_some());
    assert_eq!(handle.spawn(async { 42 }).unwrap().await.unwrap(), 42);

    let observer = handle.clone();
    handle.close().await.unwrap();
    deployment.wait_stopped().await.unwrap();
    observer.wait_closed().await.unwrap();
    assert!(matches!(
        observer.spawn(async {}),
        Err(VertxError::VertxClosed)
    ));
    assert!(
        observer
            .diagnostics_snapshot()
            .active_thread_operations
            .is_empty()
    );
}

#[rstest]
#[tokio::test]
async fn task_failure_leaves_the_deployment_under_application_control(vertx: Vertx) {
    let (deployment, task) = super::support::start_local(&vertx, |ctx| async move {
        ctx.spawn(async { Err::<(), _>("business") })
    })
    .await;
    assert_eq!(task.await.unwrap(), Err("business"));
    assert!(vertx.deployment(deployment.id()).is_some());
    deployment.stop().await.unwrap();
    assert!(!vertx.is_work_admission_closed());
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn calls_to_another_instance_use_the_destination_lifetime() {
    let origin = vertx();
    let target = vertx();
    let other = target.clone();
    let (_deployment, (stopping, info)) =
        super::support::start_local(&origin, move |ctx| async move {
            let execution = ExecutionInfo::current().unwrap();
            assert_eq!(
                ctx.deployment().map(|deployment| deployment.id()),
                execution.deployment_id
            );
            let source_thread = std::thread::current().id();
            let received = other
                .spawn(async move {
                    assert_ne!(std::thread::current().id(), source_thread);
                    ExecutionInfo::current().unwrap()
                })?
                .await?;
            assert_eq!(ExecutionInfo::current(), Some(execution));
            Ok((other.wait_for_stop_signal(), received))
        })
        .await;

    assert!(matches!(info.executor_thread, ExecutorThread::EventLoop(_)));
    assert_eq!(info.deployment_id, None);
    origin.close().await.unwrap();
    tokio::pin!(stopping);
    assert!(futures::poll!(&mut stopping).is_pending());
    target.close().await.unwrap();
    assert!(futures::poll!(Box::pin(stopping)).is_ready());
}

#[tokio::test]
async fn close_drains_instance_tasks_and_consumers_independently_of_deployments() {
    const INSTANCE: MessageAddress<u32> = MessageAddress::new("instance");
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(DiagnosticsOptions::default().with_task_details(true))
        .build()
        .unwrap();
    let (deployment, _) = capture(&vertx).await;
    let (ready, registered) = oneshot::channel();
    let mut task = call_on_context(&vertx, move |ctx| {
        ctx.spawn(async move {
            let consumer = observe(
                vertx_rs::EventLoopContext::try_current()?
                    .vertx()
                    .event_bus()
                    .consumer(&INSTANCE)?,
                None,
            )?;
            let info = ExecutionInfo::current().unwrap();
            ready.send((consumer, info)).ok();
            pending::<Result<()>>().await
        })
    })
    .await
    .unwrap();
    let ((consumer, mut observed), info) = registered.await.unwrap();
    assert_eq!(info.deployment_id, None);
    let snapshot = vertx.diagnostics_snapshot();
    assert!(
        snapshot
            .tasks
            .iter()
            .any(|record| record.task_id == task.id()
                && record.context_id == info.context_id
                && record.deployment_id.is_none())
    );

    deployment.stop().await.unwrap();
    assert!(futures::poll!(&mut task).is_pending());
    vertx.event_bus().send(&INSTANCE, 42).await.unwrap();
    assert_eq!(observed.recv().await.unwrap().into_body(), 42);
    vertx.close().await.unwrap();
    assert!(vertx.spawn(async {}).is_err());
    assert!(matches!(
        task.await,
        Err(vertx_rs::task::JoinError::Cancelled)
    ));
    assert!(matches!(
        consumer.wait_closed().await,
        Err(VertxError::VertxClosed)
    ));
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!(snapshot.active_tasks, 0);
    assert_eq!(snapshot.active_consumers, 0);
    assert!(snapshot.active_thread_operations.is_empty());
}

#[tokio::test]
async fn instance_close_releases_resources_obtained_from_current() {
    const CLOSED: MessageAddress<()> = MessageAddress::new("closed");
    struct Dropped(Option<oneshot::Sender<()>>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.take().unwrap().send(()).ok();
        }
    }

    let vertx = vertx();
    let (ready, started) = oneshot::channel();
    let (destroyed, observed) = oneshot::channel();
    let task = call_on_context(&vertx, move |ctx| {
        let instance = ctx.vertx().clone();
        ctx.spawn(async move {
            let _guard = Dropped(Some(destroyed));
            ready
                .send((instance.event_bus(), instance.wait_for_stop_signal()))
                .ok();
            pending::<Result<()>>().await
        })
    })
    .await
    .unwrap();
    let (event_bus, stopping) = started.await.unwrap();

    let retained = vertx.deploy(local(|_| async { Ok(()) })).await.unwrap();
    let pending = vertx.deploy(local(|_| async { Ok(()) }));
    vertx.close().await.unwrap();
    assert!(futures::poll!(Box::pin(stopping)).is_ready());
    assert!(matches!(
        event_bus.send(&CLOSED, ()).await,
        Err(VertxError::VertxClosed)
    ));
    assert!(matches!(pending.await, Err(VertxError::VertxClosed)));
    tokio::time::timeout(Duration::from_secs(3), observed)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        task.await,
        Err(vertx_rs::task::JoinError::Cancelled)
    ));
    tokio::time::timeout(Duration::from_secs(3), retained.wait_stopped())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn retained_subscription_does_not_prevent_event_loop_shutdown() {
    const RETAINED: MessageAddress<()> = MessageAddress::new("retained");
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let (report, exited) = oneshot::channel();
    let consumer = call_on_context(&vertx, move |ctx| {
        report_on_thread_exit(report);
        ctx.vertx()
            .event_bus()
            .consumer(&RETAINED)?
            .register(|_| Ok(()))
    })
    .await
    .unwrap();

    vertx.close().await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), exited)
        .await
        .expect("retained handler handle held the EventLoop alive")
        .unwrap();
    assert!(matches!(
        consumer.wait_closed().await,
        Err(VertxError::VertxClosed)
    ));
}

#[rstest]
#[tokio::test]
async fn worker_context_handle_preserves_identity_without_extending_the_deployment(vertx: Vertx) {
    let (send, receive) = oneshot::channel();
    let service = vertx
        .deploy_worker(super::support::worker(move |ctx| async move {
            send.send((ctx.handle(), ExecutionInfo::current().unwrap()))
                .ok();
            Ok(())
        }))
        .await
        .unwrap();
    let (context_handle, execution) = receive.await.unwrap();
    let incoming = context_handle.clone();
    let job = std::thread::spawn(move || {
        incoming
            .spawn(async move {
                let ctx = vertx_rs::WorkerContext::try_current().unwrap();
                assert_eq!(ctx.id(), execution.context_id);
                assert_eq!(
                    vertx_rs::ContextHandle::try_current().unwrap().id(),
                    ctx.id()
                );
                tokio::task::yield_now().await;
                assert_eq!(ExecutionInfo::current(), Some(execution));
                ctx.spawn(async { 42 }).unwrap().await.unwrap()
            })
            .unwrap()
    })
    .join()
    .unwrap();
    assert_eq!(job.await.unwrap(), 42);
    service.stop().await.unwrap();
    assert!(context_handle.is_stopping());
    assert!(
        matches!(context_handle.spawn(async{}),Err(VertxError::DeploymentUnavailable(id)) if id==service.id())
    );
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn a_service_can_explicitly_start_an_independent_root(vertx: Vertx) {
    let (send, receive) = oneshot::channel();
    let parent = vertx
        .deployer()
        .start(async move |ctx| {
            let child = ctx.deployer().start(async |_| Ok(())).await?;
            let root = ctx.vertx().deployer().start(async |_| Ok(())).await?;
            send.send((child, root)).unwrap();
            Ok(())
        })
        .await
        .unwrap();
    let (child, root) = receive.await.unwrap();
    parent.stop().await.unwrap();
    child.wait_stopped().await.unwrap();
    assert!(futures::poll!(Box::pin(root.wait_stopped())).is_pending());
    root.stop().await.unwrap();
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn abort_handle_cancels_a_detached_task_and_notifies_after_drop(vertx: Vertx) {
    let (ready, started) = oneshot::channel();
    let (notify, dropped) = oneshot::channel();
    let task = vertx
        .spawn(async move {
            let guard =
                std::mem::DropGuard::new(notify, |tx| tx.send(ExecutionInfo::current()).unwrap());
            ready.send(ExecutionInfo::current()).unwrap();
            pending::<()>().await;
            drop(guard);
        })
        .unwrap();
    let abort = task.abort_handle();
    drop(task);
    let info = started.await.unwrap();
    assert!(info.is_some());
    assert!(!abort.is_finished());
    abort.abort();
    assert_eq!(dropped.await.unwrap(), info);
    vertx.close().await.unwrap();
    assert!(abort.is_finished());
}

#[rstest]
#[tokio::test]
async fn self_join_is_rejected_without_waiting_for_a_timeout(vertx: Vertx) {
    let (send, recv) = oneshot::channel::<vertx_rs::task::TaskHandle<()>>();
    let (report, result) = oneshot::channel();
    let task = vertx
        .spawn(async move {
            let this = recv.await.unwrap();
            report.send(this.await).unwrap();
        })
        .unwrap();
    assert!(send.send(task).is_ok());
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), result)
            .await
            .unwrap()
            .unwrap(),
        Err(vertx_rs::task::JoinError::WouldDeadlock)
    ));
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn current_handle_requires_an_active_context(vertx: Vertx) {
    use vertx_rs::ContextHandle;
    fn assert_unmanaged() {
        assert!(matches!(
            ContextHandle::try_current(),
            Err(VertxError::ContextMismatch)
        ));
    }
    assert_unmanaged();
    struct Probe;
    impl Verticle for Probe {
        async fn start(&mut self, ctx: &vertx_rs::EventLoopContext) -> Result<()> {
            assert_eq!(ContextHandle::try_current()?.id(), ctx.id());
            ctx.spawn_blocking(assert_unmanaged)?.await?;
            tokio::spawn(async { assert_unmanaged() }).await.unwrap();
            Ok(())
        }
        async fn stop(&mut self, _: &vertx_rs::StopContext) -> Result<()> {
            assert_unmanaged();
            Ok(())
        }
    }
    let service = vertx.deploy(Probe).await.unwrap();
    service.stop().await.unwrap();
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn worker_initializer_inherits_parent_and_propagates_errors(vertx: Vertx) {
    let (parent, child) = super::support::start_local(&vertx, |ctx| async move {
        ctx.deployer()
            .start_worker(|worker| async move {
                tokio::task::yield_now().await;
                assert_eq!(worker.id(), vertx_rs::WorkerContext::try_current()?.id());
                Ok(())
            })
            .await
    })
    .await;
    parent.stop().await.unwrap();
    child.wait_stopped().await.unwrap();

    let failed = vertx
        .deployer()
        .start_worker(|_| async { Err(VertxError::other("failed initializer")) })
        .await;
    assert!(
        matches!(failed, Err(VertxError::Other(failure)) if failure.message == "failed initializer")
    );
    vertx.close().await.unwrap();
}
