use super::support::{call_on_context, capture, local, observe, report_on_thread_exit, vx};
use rstest::rstest;
use std::future::pending;
use std::net::Ipv4Addr;
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{
    DiagnosticsOptions, ExecutionInfo, ExecutorThread, MessageAddress, Result, ShutdownOptions,
    TaskHandle, TcpServerOptions, ThreadingModel, Verticle, Vertx, VertxError, WorkerVerticle,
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
async fn an_external_thread_dispatches_to_the_same_event_loop(vx: Vertx) {
    const EXTERNAL: MessageAddress<u8> = MessageAddress::new("external");
    assert_local_apis_require_the_owning_event_loop(&vx).await;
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
    vx.close().await.unwrap();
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
        let deployment = vertx.current_deployment().unwrap();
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

        let failed = deployment
            .spawn(async { Err::<(), _>(VertxError::Other("spawned task failed".into())) })?;
        assert!(
            matches!(failed.await, Err(VertxError::Other(message)) if message == "spawned task failed")
        );

        let task = deployment.spawn(async move {
            assert_eq!(ExecutionInfo::current(), Some(execution));
            assert_eq!(std::thread::current().id(), thread);
            tokio::task::yield_now().await;
            assert_eq!(ExecutionInfo::current(), Some(execution));
            Ok(42)
        })?;
        assert_eq!(task.await?, 42);

        let failure: TaskHandle<()> = deployment.spawn(async move {
            assert_eq!(ExecutionInfo::current(), Some(execution));
            panic!("deployment task panic");
        })?;
        assert!(
            matches!(failure.await, Err(VertxError::Panic(message)) if message == "deployment task panic")
        );
        assert_eq!(ExecutionInfo::current(), Some(execution));

        struct Probe(Option<oneshot::Sender<(Option<ExecutionInfo>, std::thread::ThreadId)>>);
        impl Drop for Probe {
            fn drop(&mut self) {
                self.0
                    .take()
                    .unwrap()
                    .send((ExecutionInfo::current(), std::thread::current().id()))
                    .ok();
            }
        }
        let (dropped, mut drop_notice) = oneshot::channel();
        let probe = Probe(Some(dropped));
        let cancelled: TaskHandle<()> = deployment.spawn(async move {
            let _probe = probe;
            panic!("cancelled task ran");
        })?;
        cancelled.cancel();
        assert!(matches!(cancelled.await, Err(VertxError::TaskCancelled)));
        assert_eq!(drop_notice.try_recv().unwrap(), (Some(execution), thread));
        assert_eq!(ExecutionInfo::current(), Some(execution));
        Ok(())
    }

    fn check_stopping(vertx: &Vertx) -> Result<()> {
        assert_callback_skipped(vertx);
        let deployment = vertx.current_deployment().unwrap();
        assert!(matches!(
            deployment.spawn(async { Ok(()) }),
            Err(VertxError::DeploymentTerminated(id)) if id == deployment.id()
        ));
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

    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    match model {
        ThreadingModel::EventLoop => vx.deploy(|| DispatchProbe).await,
        ThreadingModel::Worker => vx.deploy_worker(|| DispatchProbe).await,
    }
    .unwrap()
    .stop()
    .await
    .unwrap();
    assert!(ExecutionInfo::current().is_none());
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn stopping_a_deployment_skips_its_queued_context_callback(vx: Vertx) {
    let (deployment, _) = capture(&vx).await;
    let target = deployment.clone();
    let vertx = vx.clone();
    let (notify, mut called) = oneshot::channel();
    deployment
        .spawn(async move {
            vertx.run_on_context(move |_| notify.send(()).unwrap());
            drop(target.stop());
            Ok(())
        })
        .unwrap()
        .await
        .unwrap();
    deployment.stopped().await.unwrap();
    assert!(matches!(
        called.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    ));
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn context_callback_panic_is_reported_and_dispatch_continues(vx: Vertx) {
    let (report, mut errors) = tokio::sync::mpsc::unbounded_channel();
    vx.set_exception_handler(move |error| report.send(error.clone()).unwrap())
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
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn blocking_future_uses_the_scope_where_it_was_created(vx: Vertx) {
    let other = super::support::vx();
    let (deployment, execution) = capture(&vx).await;
    let (poller, poll_execution) = capture(&other).await;
    let external = vx.execute_blocking(|| Ok(ExecutionInfo::current().unwrap()));
    let vertx = vx.clone();
    let (root, from_deployment) = deployment
        .spawn(async move {
            let root = external.await?;
            let deferred = vertx.execute_blocking(|| Ok(ExecutionInfo::current().unwrap()));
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
    let vertx = origin.clone();
    let (deployment, execution) = capture(&origin).await;
    let origin_id = deployment.id();
    let (timer, info) = deployment
        .spawn(async move {
            assert_eq!(vertx.current_deployment().unwrap().id(), origin_id);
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
    const INSTANCE: MessageAddress<u32> = MessageAddress::new("instance");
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
    let mut task = call_on_context(&vx, move |vertx| {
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
    vx.event_bus().try_send(&INSTANCE, 42).unwrap();
    assert_eq!(observed.recv().await.unwrap().into_body(), 42);
    vx.close().await.unwrap();
    assert_callback_skipped(&vx);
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

    let vx = vx();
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

    let retained = vx.deploy(|| local(|_| async { Ok(()) })).await.unwrap();
    let pending = vx.deploy(|| local(|_| async { Ok(()) }));
    drop(vx);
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
async fn retained_handler_handle_allows_event_loop_to_exit_after_last_owner_drops() {
    const RETAINED: MessageAddress<()> = MessageAddress::new("retained");
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let (report, exited) = oneshot::channel();
    let consumer = call_on_context(&vx, move |vertx| {
        report_on_thread_exit(report);
        vertx.event_bus().consumer(&RETAINED)?.handler(|_| Ok(()))
    })
    .await
    .unwrap();

    drop(vx);
    tokio::time::timeout(Duration::from_secs(3), exited)
        .await
        .expect("retained handler handle held the EventLoop alive")
        .unwrap();
    assert!(matches!(
        consumer.closed().await,
        Err(VertxError::VertxClosed)
    ));
}

#[rstest]
#[case::event_loop(ThreadingModel::EventLoop)]
#[case::worker(ThreadingModel::Worker)]
#[tokio::test]
async fn last_owner_drop_stops_deployments_and_tasks_holding_injected_handles(
    #[case] model: ThreadingModel,
) {
    struct Service {
        retained: Option<Vertx>,
        ready: Option<oneshot::Sender<Vertx>>,
        stopped: Option<oneshot::Sender<()>>,
        destroyed: Option<oneshot::Sender<()>>,
        exited: Option<oneshot::Sender<()>>,
    }
    impl Service {
        fn start_task(&mut self, vertx: &Vertx) -> Result<()> {
            self.retained = Some(vertx.clone());
            report_on_thread_exit(self.exited.take().unwrap());
            let ready = self.ready.take().unwrap();
            let deployment = vertx.current_deployment().unwrap();
            let instance = vertx.clone();
            deployment.spawn(async move {
                ready.send(instance.clone()).ok();
                pending::<()>().await;
                assert!(instance.is_admission_closed());
                Ok(())
            })?;
            Ok(())
        }

        async fn cleanup(&mut self, vertx: &Vertx) -> Result<()> {
            assert!(self.retained.as_ref().unwrap().is_admission_closed());
            let deployment = vertx.current_deployment().unwrap().id();
            vertx
                .execute_blocking(move || {
                    let execution = ExecutionInfo::current().unwrap();
                    assert_eq!(execution.deployment_id, Some(deployment));
                    assert_eq!(execution.thread, ExecutorThread::Worker);
                    Ok(())
                })
                .await?;
            self.stopped.take().unwrap().send(()).ok();
            Ok(())
        }
    }
    impl Verticle for Service {
        async fn start(&mut self, vertx: &Vertx) -> Result<()> {
            self.start_task(vertx)
        }

        async fn stop(&mut self, vertx: &Vertx) -> Result<()> {
            self.cleanup(vertx).await
        }
    }
    impl WorkerVerticle for Service {
        async fn start(&mut self, vertx: &Vertx) -> Result<()> {
            self.start_task(vertx)
        }

        async fn stop(&mut self, vertx: &Vertx) -> Result<()> {
            self.cleanup(vertx).await
        }
    }
    impl Drop for Service {
        fn drop(&mut self) {
            self.destroyed.take().unwrap().send(()).ok();
        }
    }

    let owner = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .shutdown_options(ShutdownOptions {
            task_drain_grace: Duration::from_millis(100),
        })
        .build()
        .unwrap();
    let last_owner = owner.clone();
    let (ready, started) = oneshot::channel();
    let (stopped, mut cleaned) = oneshot::channel();
    let (destroyed, mut drop_notice) = oneshot::channel();
    let (exited, mut thread_exit) = oneshot::channel();
    let factory = move || Service {
        retained: None,
        ready: Some(ready),
        stopped: Some(stopped),
        destroyed: Some(destroyed),
        exited: Some(exited),
    };
    let deployment = match model {
        ThreadingModel::EventLoop => owner.deploy(factory).await,
        ThreadingModel::Worker => owner.deploy_worker(factory).await,
    }
    .unwrap();
    let timeout = Duration::from_secs(5);
    let observer = tokio::time::timeout(timeout, started)
        .await
        .unwrap()
        .unwrap();
    drop(owner);
    assert!(!observer.is_admission_closed());
    let closed = last_owner.closed();
    drop(last_owner);
    assert!(observer.is_admission_closed());
    tokio::time::timeout(timeout, closed)
        .await
        .unwrap()
        .unwrap();
    deployment.stopped().await.unwrap();
    cleaned.try_recv().unwrap();
    drop_notice.try_recv().unwrap();
    thread_exit.try_recv().unwrap();
}
