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
async fn scope_from_another_thread_preserves_context_and_instance_tasks_are_independent(
    runtime: VertxRuntime,
) {
    let vx = runtime.vertx_handle();
    let (owner, (scope, thread, root)) = super::support::start_local(vx, |ctx| async move {
        let root = ctx.vertx_handle().spawn(async {
            let stop = {
                let local = vertx_rs::EventLoopContext::try_current().unwrap();
                assert!(local.deployment().is_none());
                local.wait_for_stop_signal()
            };
            stop.await;
            42
        })?;
        let captured = ctx.capture_task_scope();
        let independent = ctx.vertx_handle().new_task_scope()?;
        assert_eq!(captured.context_id(), ctx.id());
        assert_ne!(independent.context_id(), ctx.id());
        assert_eq!(independent.deployment_id(), None);
        Ok((captured, std::thread::current().id(), root))
    })
    .await;
    let target = scope.clone();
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
    assert_eq!(info.context_id, scope.context_id());
    assert_eq!(info.deployment_id, Some(owner.id()));
    owner.stop().await.unwrap();
    assert!(scope.spawn(async {}).is_err());
    assert!(!root.is_finished());
    runtime.close().await.unwrap();
    assert_eq!(root.await.unwrap(), 42);
}

#[tokio::test]
async fn one_loop_keeps_timer_messages_and_io_live_while_the_worker_is_busy() {
    let runtime = VertxRuntime::builder()
        .worker_threads(1)
        .event_loop_threads(1)
        .build()
        .unwrap();
    let vx = runtime.vertx_handle();
    const ECHO: vertx_rs::eventbus::RequestAddress<u32, u32> =
        vertx_rs::eventbus::RequestAddress::new("progress");
    let (release, wait) = std::sync::mpsc::channel();
    let (tx, rx) = oneshot::channel();
    let (owner, (addr, heartbeat, accept, work)) =
        super::support::start_local(vx, move |ctx| async move {
            let thread = std::thread::current().id();
            let mut listener = ctx.listen_tcp((Ipv4Addr::LOCALHOST, 0).into()).await?;
            let addr = listener.local_addr();
            let accept = ctx.spawn(async move {
                let _peer = listener.accept().await.unwrap();
                assert_eq!(thread, std::thread::current().id());
            })?;
            ctx.respond(&ECHO, move |n| async move {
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
        assert_eq!(vx.event_bus().request(&ECHO, 41).await.unwrap(), 42);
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
        .run(async |vx| {
            vx.deploy(Broken).await?;
            Err::<(), _>(VertxError::Other("app".into()))
        })
        .await;
    assert!(
        matches!(result,Err(VertxError::LifecycleFailed{cause,cleanup}) if cause.to_string().contains("app")&&!cleanup.is_empty())
    );
    assert!(
        runtime
            .vertx_handle()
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
    let result = std::panic::AssertUnwindSafe(runtime.run(async |vx| {
        vx.deploy_with_start(async |_| Ok(())).await?;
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
            .vertx_handle()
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
    assert!(runtime.vertx_handle().is_work_admission_closed());
    runtime.wait_closed().await.unwrap();
}

#[tokio::test]
async fn calls_to_another_instance_use_the_destination_lifetime() {
    let origin_runtime = runtime();
    let origin = origin_runtime.vertx_handle().clone();
    let target_runtime = runtime();
    let target = target_runtime.vertx_handle().clone();
    let other = target.clone();
    let (_deployment, (stopping, info)) =
        super::support::start_local(&origin, move |vertx| async move {
            let execution = ExecutionInfo::current().unwrap();
            assert_eq!(
                vertx.deployment().map(|deployment| deployment.id()),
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
        .diagnostics(DiagnosticsOptions {
            task_details: true,
            ..Default::default()
        })
        .build()
        .unwrap();
    let vx = runtime.vertx_handle();
    let (deployment, _) = capture(vx).await;
    let (ready, registered) = oneshot::channel();
    let mut task = call_on_context(vx, move |vertx| {
        vertx.spawn(async move {
            let consumer = observe(
                vertx_rs::EventLoopContext::try_current()?.consumer_builder(&INSTANCE)?,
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
    let snapshot = vx.diagnostics_snapshot();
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
    vx.event_bus().send(&INSTANCE, 42).await.unwrap();
    assert_eq!(observed.recv().await.unwrap().into_body(), 42);
    runtime.close().await.unwrap();
    assert!(vx.spawn(async {}).is_err());
    assert!(matches!(
        task.await,
        Err(vertx_rs::task::JoinError::Cancelled)
    ));
    assert!(matches!(
        consumer.wait_closed().await,
        Err(VertxError::VertxClosed)
    ));
    let snapshot = vx.diagnostics_snapshot();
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
    let vx = runtime.vertx_handle().clone();
    let (ready, started) = oneshot::channel();
    let (destroyed, observed) = oneshot::channel();
    let task = call_on_context(&vx, move |vertx| {
        let instance = vertx.vertx_handle().clone();
        vertx.spawn(async move {
            let _guard = Dropped(Some(destroyed));
            ready
                .send((instance.event_bus(), instance.wait_for_stop_signal()))
                .ok();
            pending::<Result<()>>().await
        })
    })
    .await
    .unwrap();
    let (bus, stopping) = started.await.unwrap();

    let retained = vx.deploy(local(|_| async { Ok(()) })).await.unwrap();
    let pending = vx.deploy(local(|_| async { Ok(()) }));
    drop(runtime);
    assert!(futures::poll!(Box::pin(stopping)).is_ready());
    assert!(matches!(
        bus.send(&CLOSED, ()).await,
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
    let vx = runtime.vertx_handle().clone();
    let (report, exited) = oneshot::channel();
    let consumer = call_on_context(&vx, move |vertx| {
        report_on_thread_exit(report);
        vertx.on_message(&RETAINED, |_| Ok(()))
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
async fn worker_scope_keeps_the_same_identity_and_does_not_extend_the_deployment(
    runtime: VertxRuntime,
) {
    let (send, receive) = oneshot::channel();
    let service = runtime
        .vertx_handle()
        .deploy_worker(super::support::worker(move |ctx| async move {
            send.send((ctx.capture_task_scope(), ExecutionInfo::current().unwrap()))
                .ok();
            Ok(())
        }))
        .await
        .unwrap();
    let (scope, execution) = receive.await.unwrap();
    let incoming = scope.clone();
    let job = std::thread::spawn(move || {
        incoming
            .spawn(async move {
                let ctx = vertx_rs::WorkerContext::try_current().unwrap();
                assert_eq!(ctx.id(), execution.context_id);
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
    assert!(scope.is_stopping());
    assert!(
        matches!(scope.spawn(async{}),Err(VertxError::DeploymentUnavailable(id)) if id==service.id())
    );
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn a_service_can_explicitly_start_an_independent_root(runtime: VertxRuntime) {
    let (send, receive) = oneshot::channel();
    let parent = runtime
        .vertx_handle()
        .deploy_with_start(async move |ctx| {
            let child = ctx.deploy_with_start(async |_| Ok(())).await?;
            let root = ctx
                .vertx_handle()
                .deploy_with_start(async |_| Ok(()))
                .await?;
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
        .vertx_handle()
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
        .vertx_handle()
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
    assert!(!runtime.vertx_handle().is_work_admission_closed());
    let result = runtime
        .run(async |_| Err::<(), _>(VertxError::Other("app".into())))
        .await;
    assert!(matches!(result,Err(VertxError::Other(s)) if s=="app"));
    assert!(
        runtime
            .vertx_handle()
            .diagnostics_snapshot()
            .active_thread_operations
            .is_empty()
    );
}
