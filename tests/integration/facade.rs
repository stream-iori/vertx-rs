use super::support::{call_on_context, capture, local, observe, report_on_thread_exit, runtime};
use rstest::rstest;
use std::future::pending;
use std::net::Ipv4Addr;
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{
    Result, Verticle, VertxError, VertxRuntime, diagnostics::DiagnosticsOptions,
    diagnostics::ExecutionInfo, diagnostics::ExecutorThread, eventbus::MessageAddress,
};

#[rstest]
#[tokio::test]
async fn context_handle_returns_to_the_original_event_loop(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let (owner, (context_handle, thread, root)) =
        super::support::start_local(vertx, |ctx| async move {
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
    runtime.close().await.unwrap();
    assert_eq!(root.await.unwrap(), 42);
}

#[rstest]
#[tokio::test]
async fn new_context_handle_outlives_the_creating_deployment(runtime: VertxRuntime) {
    let (deployment, independent) =
        super::support::start_local(runtime.vertx(), |ctx| async move {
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

    runtime.close().await.unwrap();
    assert!(context_handle.is_stopping());
    assert!(matches!(
        context_handle.spawn(async {}),
        Err(VertxError::VertxClosed)
    ));
}

#[tokio::test]
async fn one_loop_keeps_timer_messages_and_io_live_while_the_worker_is_busy() {
    let runtime = VertxRuntime::builder()
        .worker_threads(1)
        .event_loop_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    const ECHO: vertx_rs::eventbus::RequestAddress<u32, u32> =
        vertx_rs::eventbus::RequestAddress::new("progress");
    let (release, wait) = std::sync::mpsc::channel();
    let (tx, rx) = oneshot::channel();
    let (owner, (addr, heartbeat, accept, work)) =
        super::support::start_local(vertx, move |ctx| async move {
            let thread = std::thread::current().id();
            let mut listener = ctx.listen_tcp((Ipv4Addr::LOCALHOST, 0).into()).await?;
            let addr = listener.local_addr();
            let accept = ctx.spawn(async move {
                let _peer = listener.accept().await.unwrap();
                assert_eq!(thread, std::thread::current().id());
            })?;
            ctx.vertx()
                .event_bus()
                .respond(&ECHO, move |n| async move {
                    assert_eq!(thread, std::thread::current().id());
                    n + 1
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
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn run_awaits_cleanup_and_combines_failures(mut runtime: VertxRuntime) {
    struct Broken;
    impl Verticle for Broken {
        async fn start(&mut self, _: &vertx_rs::EventLoopContext) -> Result<()> {
            Ok(())
        }
        async fn stop(&mut self, _: &vertx_rs::StopContext) -> Result<()> {
            Err(VertxError::Other("stop".into()))
        }
    }
    let result = runtime
        .run(async |vertx| {
            vertx.deploy(Broken).await?;
            Err::<(), _>(VertxError::Other("app".into()))
        })
        .await;
    assert!(
        matches!(result,Err(VertxError::LifecycleFailed{cause,cleanup}) if cause.to_string().contains("app")&&!cleanup.is_empty())
    );
    assert!(
        runtime
            .vertx()
            .diagnostics_snapshot()
            .active_thread_operations
            .is_empty()
    );
}

#[rstest]
#[tokio::test]
async fn run_joins_before_returning_or_resuming_a_panic(
    mut runtime: VertxRuntime,
    #[values(false, true)] panic: bool,
) {
    use futures::FutureExt;
    let result = std::panic::AssertUnwindSafe(runtime.run(async |vertx| {
        vertx.deployer().start(async |_| Ok(())).await?;
        assert!(!panic, "app panic");
        Ok(42)
    }))
    .catch_unwind()
    .await;
    if panic {
        assert!(result.is_err())
    } else {
        assert_eq!(result.unwrap().unwrap(), 42)
    }
    assert!(
        runtime
            .vertx()
            .diagnostics_snapshot()
            .active_thread_operations
            .is_empty()
    );
}

#[rstest]
#[tokio::test]
async fn dropping_a_polled_run_requests_shutdown(mut runtime: VertxRuntime) {
    let mut app = Box::pin(runtime.run(async |_| pending::<Result<()>>().await));
    assert!(futures::poll!(&mut app).is_pending());
    drop(app);
    assert!(runtime.vertx().is_work_admission_closed());
    runtime.wait_closed().await.unwrap();
}

#[tokio::test]
async fn calls_to_another_instance_use_the_destination_lifetime() {
    let origin_runtime = runtime();
    let origin = origin_runtime.vertx().clone();
    let target_runtime = runtime();
    let target = target_runtime.vertx().clone();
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
    origin_runtime.close().await.unwrap();
    tokio::pin!(stopping);
    assert!(futures::poll!(&mut stopping).is_pending());
    target_runtime.close().await.unwrap();
    assert!(futures::poll!(Box::pin(stopping)).is_ready());
}

#[tokio::test]
async fn close_drains_instance_tasks_and_consumers_independently_of_deployments() {
    const INSTANCE: MessageAddress<u32> = MessageAddress::new("instance");
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(DiagnosticsOptions::default().with_task_details(true))
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let (deployment, _) = capture(vertx).await;
    let (ready, registered) = oneshot::channel();
    let mut task = call_on_context(vertx, move |ctx| {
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
    runtime.close().await.unwrap();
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
async fn resources_from_current_do_not_keep_the_instance_alive() {
    const CLOSED: MessageAddress<()> = MessageAddress::new("closed");
    struct Dropped(Option<oneshot::Sender<()>>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.take().unwrap().send(()).ok();
        }
    }

    let runtime = runtime();
    let vertx = runtime.vertx().clone();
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
    drop(runtime);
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
async fn retained_handler_handle_allows_event_loop_to_exit_after_runtime_drops() {
    const RETAINED: MessageAddress<()> = MessageAddress::new("retained");
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx().clone();
    let (report, exited) = oneshot::channel();
    let consumer = call_on_context(&vertx, move |ctx| {
        report_on_thread_exit(report);
        ctx.vertx().event_bus().on_message(&RETAINED, |_| Ok(()))
    })
    .await
    .unwrap();

    drop(runtime);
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
async fn worker_context_handle_preserves_identity_without_extending_the_deployment(
    runtime: VertxRuntime,
) {
    let (send, receive) = oneshot::channel();
    let service = runtime
        .vertx()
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
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn a_service_can_explicitly_start_an_independent_root(runtime: VertxRuntime) {
    let (send, receive) = oneshot::channel();
    let parent = runtime
        .vertx()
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
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn abort_handle_cancels_a_detached_task_and_notifies_after_drop(runtime: VertxRuntime) {
    let (ready, started) = oneshot::channel();
    let (notify, dropped) = oneshot::channel();
    let task = runtime
        .vertx()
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
    runtime.close().await.unwrap();
    assert!(abort.is_finished());
}

#[rstest]
#[tokio::test]
async fn self_join_is_rejected_without_waiting_for_a_timeout(runtime: VertxRuntime) {
    let (send, recv) = oneshot::channel::<vertx_rs::task::JoinHandle<()>>();
    let (report, result) = oneshot::channel();
    let task = runtime
        .vertx()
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
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn disabled_run_does_nothing_and_a_failed_body_still_closes(mut runtime: VertxRuntime) {
    tokio::select! {
        _ = std::future::ready(()) => (),
        _ = runtime.run(async |_|Ok(())), if false => unreachable!(),
    }
    assert!(!runtime.vertx().is_work_admission_closed());
    let result = runtime
        .run(async |_| Err::<(), _>(VertxError::Other("app".into())))
        .await;
    assert!(matches!(result,Err(VertxError::Other(s)) if s=="app"));
    assert!(
        runtime
            .vertx()
            .diagnostics_snapshot()
            .active_thread_operations
            .is_empty()
    );
}

#[rstest]
#[tokio::test]
async fn current_handle_requires_an_active_context(runtime: VertxRuntime) {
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
    let service = runtime.vertx().deploy(Probe).await.unwrap();
    service.stop().await.unwrap();
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn worker_initializer_inherits_parent_and_propagates_errors(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let (parent, child) = super::support::start_local(vertx, |ctx| async move {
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
        .start_worker(|_| async { Err(VertxError::Other("failed initializer".into())) })
        .await;
    assert!(matches!(failed, Err(VertxError::Other(message)) if message == "failed initializer"));
    runtime.close().await.unwrap();
}
