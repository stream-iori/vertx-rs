use super::support::{call_on_context, capture, local, observe, report_on_thread_exit, runtime};
use rstest::rstest;
use std::future::pending;
use std::net::Ipv4Addr;
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{
    DiagnosticsOptions, ExecutionInfo, ExecutorThread, MessageAddress, Result, TcpServerOptions,
    ThreadingModel, Verticle, Vertx, VertxError, VertxRuntime, WorkerVerticle,
};

async fn assert_local_apis_require_the_owning_event_loop(vertx: &Vertx) {
    let addr = (Ipv4Addr::LOCALHOST, 0).into();
    assert!(matches!(
        vertx.spawn_local(async { Ok(()) }),
        Err(VertxError::ContextMismatch)
    ));
    assert!(matches!(
        vertx.listen_tcp(addr).await,
        Err(VertxError::ContextMismatch)
    ));
    assert!(matches!(
        vertx
            .serve_tcp_local(addr, TcpServerOptions::default(), async |_| Ok(()))
            .await,
        Err(VertxError::ContextMismatch)
    ));
}

#[rstest]
#[tokio::test]
async fn an_external_thread_dispatches_to_the_same_event_loop(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const EXTERNAL: MessageAddress<u8> = MessageAddress::new("external");
    assert_local_apis_require_the_owning_event_loop(vx).await;
    let vertx = vx.clone();
    let outside = std::thread::spawn(move || {
        assert!(ExecutionInfo::current().is_none());
        assert!(vertx.current_deployment().is_none());
        let inbox = vertx.event_bus().consumer(&EXTERNAL).unwrap();
        let caller = std::thread::current().id();
        let (report_first, first) = oneshot::channel();
        vertx.run_on_context(move |vertx| {
            assert!(vertx.current_deployment().is_none());
            let execution = ExecutionInfo::current().unwrap();
            let thread = std::thread::current().id();
            assert_ne!(thread, caller);
            let (_subscription, observed) = observe(inbox, None).unwrap();
            report_first.send((execution, thread, observed)).unwrap();
        });
        let (report_second, second) = oneshot::channel();
        vertx.run_on_context(move |vertx| {
            assert!(vertx.current_deployment().is_none());
            let execution = ExecutionInfo::current().unwrap();
            report_second
                .send((execution, std::thread::current().id()))
                .unwrap();
        });
        assert!(ExecutionInfo::current().is_none());
        (first, second)
    });
    let (first, second) = outside.join().unwrap();
    let (first_execution, first_thread, mut observed) = first.await.unwrap();
    let (second_execution, second_thread) = second.await.unwrap();
    assert!(matches!(
        first_execution.thread,
        ExecutorThread::EventLoop(_)
    ));
    assert_eq!(first_execution.thread, second_execution.thread);
    assert_eq!(first_thread, second_thread);
    assert_ne!(first_execution.context_id, second_execution.context_id);
    vx.event_bus().send(&EXTERNAL, 42).await.unwrap();
    assert_eq!(observed.recv().await.unwrap().into_body(), 42);
    assert!(ExecutionInfo::current().is_none());
    runtime.close().await.unwrap();
}

fn assert_callback_skipped(vertx: &Vertx) {
    let (notify, mut called) = oneshot::channel();
    vertx.run_on_context(move |_| notify.send(()).unwrap());
    assert!(matches!(
        called.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    ));
}

#[rstest]
#[case::event_loop(ThreadingModel::EventLoop)]
#[case::worker(ThreadingModel::Worker)]
#[tokio::test]
async fn dispatch_inherits_the_current_deployment_and_runs_after_submission(
    #[case] model: ThreadingModel,
) {
    async fn verify(vertx: &Vertx) -> Result<()> {
        let execution = ExecutionInfo::current().unwrap();
        let thread = std::thread::current().id();
        if execution.threading_model == ThreadingModel::Worker {
            assert_local_apis_require_the_owning_event_loop(vertx).await;
        }

        let (notify_called, mut called) = oneshot::channel();
        vertx.run_on_context(move |vertx| {
            assert_eq!(ExecutionInfo::current(), Some(execution));
            assert_eq!(std::thread::current().id(), thread);
            assert_eq!(
                vertx.current_deployment().map(|deployment| deployment.id()),
                execution.deployment_id
            );
            notify_called.send(()).unwrap();
        });
        assert!(matches!(
            called.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        called.await.unwrap();

        assert_eq!(ExecutionInfo::current(), Some(execution));
        Ok(())
    }

    fn check_stopping(vertx: &Vertx) -> Result<()> {
        assert_callback_skipped(vertx);
        Ok(())
    }

    struct DispatchProbe;

    impl Verticle for DispatchProbe {
        async fn start(&mut self, vertx: &Vertx) -> Result<()> {
            verify(vertx).await
        }

        async fn stop(&mut self, vertx: &Vertx) -> Result<()> {
            check_stopping(vertx)
        }
    }

    impl WorkerVerticle for DispatchProbe {
        async fn start(&mut self, vertx: &Vertx) -> Result<()> {
            verify(vertx).await
        }

        async fn stop(&mut self, vertx: &Vertx) -> Result<()> {
            check_stopping(vertx)
        }
    }

    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vx = runtime.vertx();
    match model {
        ThreadingModel::EventLoop => vx.deploy(DispatchProbe).await,
        ThreadingModel::Worker => vx.deploy_worker(DispatchProbe).await,
    }
    .unwrap()
    .stop()
    .await
    .unwrap();
    assert!(ExecutionInfo::current().is_none());
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn stopping_a_deployment_skips_its_queued_context_callback(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    let (notify, mut called) = oneshot::channel();
    let (release, ready) = oneshot::channel();
    let (deployment, task) = super::support::start_local(vx, move |vertx| async move {
        let target = vertx.current_deployment().unwrap();
        let instance = vertx.clone();
        let task = vertx.spawn_local(async move {
            ready.await.unwrap();
            instance.run_on_context(move |_| notify.send(()).unwrap());
            drop(target.stop());
            Ok(())
        })?;
        Ok(task)
    })
    .await;
    release.send(()).unwrap();
    task.await.unwrap();
    deployment.stopped().await.unwrap();
    assert!(matches!(
        called.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    ));
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn context_callback_panic_is_reported_and_dispatch_continues(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    let (report, mut errors) = tokio::sync::mpsc::unbounded_channel();
    runtime
        .set_exception_handler(move |error| report.send(error.clone()).unwrap())
        .unwrap();

    vx.run_on_context(|_| panic!("context callback panic"));
    let error = tokio::time::timeout(Duration::from_secs(3), errors.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(error, VertxError::Panic(message) if message == "context callback panic"));

    let (notify_called, called) = oneshot::channel();
    vx.run_on_context(move |_| notify_called.send(()).unwrap());
    tokio::time::timeout(Duration::from_secs(3), called)
        .await
        .unwrap()
        .unwrap();
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn blocking_future_uses_the_scope_where_it_was_created(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    let other_runtime = super::support::runtime();
    let other = other_runtime.vertx().clone();
    let external = vx.execute_blocking(|| Ok(ExecutionInfo::current().unwrap()));
    let (deployment, (execution, root, from_deployment)) =
        super::support::start_local(vx, move |vertx| async move {
            let execution = ExecutionInfo::current().unwrap();
            let root = external.await?;
            let deferred = vertx.execute_blocking(|| Ok(ExecutionInfo::current().unwrap()));
            Ok((execution, root, deferred))
        })
        .await;
    assert_eq!(root.deployment_id, None);
    assert_eq!(root.thread, ExecutorThread::Worker);

    let (_poller, blocking) = super::support::start_local(&other, move |_| async move {
        let poll_execution = ExecutionInfo::current().unwrap();
        let blocking = from_deployment.await?;
        assert_eq!(ExecutionInfo::current(), Some(poll_execution));
        Ok(blocking)
    })
    .await;
    assert_eq!(blocking.context_id, execution.context_id);
    assert_eq!(blocking.deployment_id, Some(deployment.id()));
    assert_eq!(blocking.threading_model, execution.threading_model);
    assert_eq!(blocking.thread, ExecutorThread::Worker);
    deployment.stop().await.unwrap();
    runtime.close().await.unwrap();
    other_runtime.close().await.unwrap();
}

#[tokio::test]
async fn calls_to_another_instance_use_the_destination_lifetime() {
    let origin_runtime = runtime();
    let origin = origin_runtime.vertx().clone();
    let target_runtime = runtime();
    let target = target_runtime.vertx().clone();
    let other = target.clone();
    let (_deployment, (timer, info)) =
        super::support::start_local(&origin, move |vertx| async move {
            let execution = ExecutionInfo::current().unwrap();
            assert_eq!(
                vertx.current_deployment().map(|deployment| deployment.id()),
                execution.deployment_id
            );
            assert!(other.current_deployment().is_none());
            assert_local_apis_require_the_owning_event_loop(&other).await;
            let source_thread = std::thread::current().id();
            let (report_execution, callback_ran) = oneshot::channel();
            other.run_on_context(move |vertx| {
                let info = ExecutionInfo::current().expect("destination execution");
                assert_ne!(info.context_id, execution.context_id);
                assert_ne!(std::thread::current().id(), source_thread);
                assert!(vertx.current_deployment().is_none());
                report_execution.send(info).unwrap();
            });
            let received = callback_ran.await.unwrap();
            assert_eq!(ExecutionInfo::current(), Some(execution));
            Ok((other.timer(Duration::from_secs(60))?, received))
        })
        .await;

    assert!(matches!(info.thread, ExecutorThread::EventLoop(_)));
    assert_eq!(info.deployment_id, None);
    origin_runtime.close().await.unwrap();
    assert!(!timer.is_cancelled());
    target_runtime.close().await.unwrap();
    assert!(timer.is_cancelled());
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
    let vx = runtime.vertx();
    let (deployment, _) = capture(vx).await;
    let (ready, registered) = oneshot::channel();
    let mut task = call_on_context(vx, move |vertx| {
        let bus = vertx.event_bus();
        vertx.spawn_local(async move {
            let consumer = observe(bus.consumer(&INSTANCE)?, None)?;
            let info = ExecutionInfo::current().unwrap();
            ready.send((consumer, info)).ok();
            pending::<Result<()>>().await
        })
    })
    .await
    .unwrap();
    let ((consumer, mut observed), info) = registered.await.unwrap();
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
    assert!(futures::poll!(&mut task).is_pending());
    vx.event_bus().send(&INSTANCE, 42).await.unwrap();
    assert_eq!(observed.recv().await.unwrap().into_body(), 42);
    runtime.close().await.unwrap();
    assert_callback_skipped(vx);
    assert!(matches!(task.await, Err(VertxError::TaskCancelled)));
    assert!(matches!(
        consumer.closed().await,
        Err(VertxError::VertxClosed)
    ));
    let snapshot = vx.diagnostics();
    assert_eq!(snapshot.active_tasks, 0);
    assert_eq!(snapshot.active_consumers, 0);
    assert!(snapshot.threads.is_empty());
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
    let vx = runtime.vertx().clone();
    let (ready, started) = oneshot::channel();
    let (destroyed, observed) = oneshot::channel();
    let task = call_on_context(&vx, move |vertx| {
        let instance = vertx.clone();
        vertx.spawn_local(async move {
            let _guard = Dropped(Some(destroyed));
            ready
                .send((
                    instance.event_bus(),
                    instance.timer(Duration::from_secs(60))?,
                ))
                .ok();
            pending::<Result<()>>().await
        })
    })
    .await
    .unwrap();
    let (bus, timer) = started.await.unwrap();

    let retained = vx.deploy(local(|_| async { Ok(()) })).await.unwrap();
    let pending = vx.deploy(local(|_| async { Ok(()) }));
    drop(runtime);
    assert!(timer.is_cancelled());
    assert!(matches!(
        bus.consumer(&CLOSED),
        Err(VertxError::VertxClosed)
    ));
    assert!(matches!(pending.await, Err(VertxError::VertxClosed)));
    tokio::time::timeout(Duration::from_secs(3), observed)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(task.await, Err(VertxError::TaskCancelled)));
    tokio::time::timeout(Duration::from_secs(3), retained.stopped())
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
    let vx = runtime.vertx().clone();
    let (report, exited) = oneshot::channel();
    let consumer = call_on_context(&vx, move |vertx| {
        report_on_thread_exit(report);
        vertx.event_bus().consumer(&RETAINED)?.handler(|_| Ok(()))
    })
    .await
    .unwrap();

    drop(runtime);
    tokio::time::timeout(Duration::from_secs(3), exited)
        .await
        .expect("retained handler handle held the EventLoop alive")
        .unwrap();
    assert!(matches!(
        consumer.closed().await,
        Err(VertxError::VertxClosed)
    ));
}
