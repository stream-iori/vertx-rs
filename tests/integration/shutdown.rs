//! Stop/close ordering, deadlines, joins and deadlock rejection.

use super::support::{call_on_context, echo, local, report_on_thread_exit, runtime};
use rstest::rstest;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{
    Result, Verticle, VertxError, VertxRuntime, WorkerVerticle, diagnostics::ExecutionInfo,
    diagnostics::ExecutorThread, eventbus::MessageAddress, eventbus::RequestAddress,
    runtime::ShutdownOptions,
};

#[tokio::test]
async fn close_wait_timeout_leaves_cooperative_task_drain_running() {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .shutdown_options(
            ShutdownOptions::default().with_task_drain_timeout(Duration::from_secs(5)),
        )
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let (started, ready) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let task = call_on_context(vertx, move |ctx| {
        let stopping = ctx.wait_for_stop_signal();
        ctx.spawn(async move {
            started.send(()).unwrap();
            stopping.await;
            wait.await.unwrap();
        })
    })
    .await
    .unwrap();
    ready.await.unwrap();

    assert!(
        tokio::time::timeout(Duration::ZERO, runtime.close())
            .await
            .is_err()
    );
    release.send(()).unwrap();
    task.await.unwrap();
    runtime.wait_closed().await.unwrap();
}

#[tokio::test]
async fn stop_timeout_reports_error_then_cleanup_continues() {
    struct SlowStop(Option<oneshot::Receiver<()>>);
    impl Verticle for SlowStop {
        async fn start(&mut self, _ctx: &vertx_rs::EventLoopContext) -> Result<()> {
            Ok(())
        }
        async fn stop(&mut self, _ctx: &vertx_rs::StopContext) -> Result<()> {
            self.0.take().unwrap().await.ok();
            assert!(ExecutionInfo::current() == ExecutionInfo::current());
            Ok(())
        }
    }
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .shutdown_options(
            ShutdownOptions::default().with_task_drain_timeout(Duration::from_millis(15)),
        )
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let (tx, rx) = oneshot::channel();
    let id = vertx.deploy(SlowStop(Some(rx))).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::ZERO, id.stop())
            .await
            .is_err()
    );
    tx.send(()).unwrap();
    id.wait_stopped().await.unwrap();
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn stop_can_execute_blocking_cleanup_during_global_close(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    struct Cleanup;
    impl Verticle for Cleanup {
        async fn start(&mut self, _ctx: &vertx_rs::EventLoopContext) -> Result<()> {
            Ok(())
        }
        async fn stop(&mut self, ctx: &vertx_rs::StopContext) -> Result<()> {
            assert_eq!(ctx.spawn_blocking(|| 42)?.await?, 42);
            assert!(vertx_rs::EventLoopContext::try_current().is_err());

            Ok(())
        }
    }
    vertx.deploy(Cleanup).await.unwrap();
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn undeploy_waits_for_detached_blocking_work_from_stop(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    struct Cleanup {
        release: Option<std::sync::mpsc::Receiver<()>>,
        destroyed: Option<oneshot::Sender<()>>,
    }
    impl Verticle for Cleanup {
        async fn start(&mut self, _ctx: &vertx_rs::EventLoopContext) -> Result<()> {
            Ok(())
        }

        async fn stop(&mut self, ctx: &vertx_rs::StopContext) -> Result<()> {
            let (started, running) = oneshot::channel();
            let release = self.release.take().unwrap();
            tokio::select! {
                            result = ctx.spawn_blocking(move || {
                                started.send(()).unwrap();
                                let _ = release.recv();

            })? => {
                                result?;
                                panic!("blocking cleanup must wait for release");
                            }
                            result = running => result.unwrap(),
                        }
            Ok(())
        }
    }

    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = self.destroyed.take().unwrap().send(());
        }
    }

    let (release, wait) = std::sync::mpsc::channel();
    let (destroyed, destruction) = oneshot::channel();
    let (thread, thread_info) = oneshot::channel();
    let id = vertx
        .deployer()
        .deploy_with_factory(move || {
            let _ = thread.send(tokio::runtime::Handle::current());
            Cleanup {
                release: Some(wait),
                destroyed: Some(destroyed),
            }
        })
        .await
        .unwrap();
    let driver = thread_info.await.unwrap();
    id.begin_stop();
    destruction.await.unwrap();
    // Let the owning EventLoop finish the poll that destroyed the verticle.
    driver.spawn(async {}).await.unwrap();

    id.begin_stop();

    let undeploy = id.wait_stopped();
    tokio::pin!(undeploy);
    assert!(futures::poll!(&mut undeploy).is_pending());
    release.send(()).unwrap();
    undeploy.await.unwrap();
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn close_is_idempotent_cancels_global_resources_and_rejects_work(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const ECHO: RequestAddress<String, String> = RequestAddress::new("echo");
    const EXTERNAL: MessageAddress<()> = MessageAddress::new("external");
    echo(vertx, &ECHO).await;
    let event_bus = vertx.event_bus();
    let (external, _) =
        super::support::observe_on_instance(vertx, &EXTERNAL, Default::default(), None).await;
    let wait = vertx.run_until_stopping(std::future::pending::<()>());
    let (a, b) = tokio::join!(runtime.close(), runtime.close());
    a.unwrap();
    b.unwrap();
    runtime.close().await.unwrap();
    assert_eq!(wait.await, None);
    assert!(matches!(
        external.wait_closed().await,
        Err(VertxError::VertxClosed)
    ));
    assert!(matches!(
        event_bus.send(&EXTERNAL, ()).await,
        Err(VertxError::VertxClosed)
    ));
    assert!(matches!(
        event_bus.publish(&EXTERNAL, ()),
        Err(VertxError::VertxClosed)
    ));
    assert!(matches!(
        event_bus.request(&ECHO, "x".to_owned()).await,
        Err(VertxError::VertxClosed)
    ));
    assert!(matches!(vertx.new_context(), Err(VertxError::VertxClosed)));
    assert!(matches!(
        vertx.deploy(local(|_| async { Ok(()) })).await,
        Err(VertxError::VertxClosed)
    ));
    assert!(matches!(
        vertx.spawn(async {}),
        Err(VertxError::VertxClosed)
    ));
}

#[rstest]
#[tokio::test]
async fn close_stage_log_panics_leave_owner_drop_cleanup_running(runtime: VertxRuntime) {
    let vertx = runtime.vertx().clone();
    use tracing_subscriber::prelude::*;

    struct PanicOnCloseStage(Arc<AtomicUsize>);
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for PanicOnCloseStage {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let metadata = event.metadata();
            if metadata.target() == "vertx_rs::diagnostics"
                && metadata.fields().field("stage").is_some()
                && metadata.fields().field("deployment_id").is_none()
            {
                self.0.fetch_add(1, Ordering::Relaxed);
                panic!("close stage subscriber panic");
            }
        }
    }

    let (report, mut exited) = oneshot::channel();
    call_on_context(&vertx, move |_| {
        report_on_thread_exit(report);
        Ok(())
    })
    .await
    .unwrap();

    let closed = runtime.wait_closed();
    let events = Arc::new(AtomicUsize::new(0));
    let subscriber = tracing_subscriber::registry().with(PanicOnCloseStage(events.clone()));
    tracing::subscriber::with_default(subscriber, || drop(runtime));
    assert_ne!(events.load(Ordering::Relaxed), 0);

    tokio::time::timeout(Duration::from_secs(3), closed)
        .await
        .unwrap()
        .unwrap();
    assert!(events.load(Ordering::Relaxed) > 1);
    exited.try_recv().unwrap();
}

#[rstest]
#[tokio::test]
async fn concurrent_close_requests_run_stop_once(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    struct CountStops(Arc<AtomicUsize>);
    impl Verticle for CountStops {
        async fn start(&mut self, _ctx: &vertx_rs::EventLoopContext) -> Result<()> {
            Ok(())
        }

        async fn stop(&mut self, _ctx: &vertx_rs::StopContext) -> Result<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    let stops = Arc::new(AtomicUsize::new(0));
    let count = stops.clone();
    vertx.deploy(CountStops(count)).await.unwrap();
    let ready = Barrier::new(2);
    std::thread::scope(|threads| {
        let request = threads.spawn(|| {
            ready.wait();
            runtime.close()
        });
        ready.wait();
        runtime.begin_close().unwrap();
        drop(request.join().unwrap());
    });

    let (first, second) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(runtime.wait_closed(), runtime.wait_closed())
    })
    .await
    .unwrap();
    first.unwrap();
    second.unwrap();
    assert_eq!(stops.load(Ordering::SeqCst), 1);
}

#[rstest]
#[tokio::test]
async fn own_context_can_start_stop_but_cannot_wait_for_cleanup(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let (tx, rx) = oneshot::channel();
    let closed = runtime.wait_closed();
    let deployment = vertx
        .deploy(local(move |ctx| async move {
            let current = ctx.deployment().unwrap();
            let context_handle = ctx.handle();
            ctx.spawn(async move {
                assert!(matches!(
                    current.wait_stopped().await,
                    Err(VertxError::WouldDeadlock)
                ));
                assert!(matches!(closed.await, Err(VertxError::WouldDeadlock)));
                assert!(matches!(
                    current.stop().await,
                    Err(VertxError::WouldDeadlock)
                ));
                current.begin_stop();
                assert!(matches!(
                    context_handle.spawn(async {}),
                    Err(VertxError::DeploymentUnavailable(_))
                ));
                tx.send(()).ok();
            })?;
            Ok(())
        }))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), rx)
        .await
        .unwrap()
        .unwrap();
    deployment.wait_stopped().await.unwrap();
    assert!(!vertx.is_work_admission_closed());
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn close_during_start_cancels_deploy_without_cleanup_error(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let (tx, rx) = oneshot::channel();
    let owner = vertx.clone();
    let deployment = tokio::spawn(async move {
        owner
            .deploy(local(move |_| async move {
                tx.send(()).ok();
                std::future::pending::<Result<()>>().await
            }))
            .await
    });
    rx.await.unwrap();
    runtime.close().await.unwrap();
    assert!(matches!(
        deployment.await.unwrap(),
        Err(VertxError::DeploymentUnavailable(_))
    ));
}

#[rstest]
#[tokio::test]
async fn stop_error_is_returned_and_resources_still_close(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const BAD_STOP: MessageAddress<()> = MessageAddress::new("bad-stop");
    struct BadStop;
    impl Verticle for BadStop {
        async fn start(&mut self, ctx: &vertx_rs::EventLoopContext) -> Result<()> {
            ctx.vertx().event_bus().on_message(&BAD_STOP, |_| Ok(()))?;
            Ok(())
        }
        async fn stop(&mut self, _ctx: &vertx_rs::StopContext) -> Result<()> {
            Err(VertxError::Other("stop failed".into()))
        }
    }
    vertx.deploy(BadStop).await.unwrap();
    let event_bus = vertx.event_bus();
    assert!(matches!(
        runtime.close().await,
        Err(VertxError::CleanupFailed(_))
    ));
    assert!(vertx.is_work_admission_closed());
    assert!(matches!(
        event_bus.send(&BAD_STOP, ()).await,
        Err(VertxError::VertxClosed)
    ));
    assert!(matches!(
        runtime.close().await,
        Err(VertxError::CleanupFailed(_))
    ));
}

#[rstest]
#[tokio::test]
async fn concurrent_undeploy_runs_stop_exactly_once(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    struct OnceStop {
        count: Arc<AtomicUsize>,
        release: Option<oneshot::Receiver<()>>,
        started: Option<oneshot::Sender<()>>,
    }
    impl Verticle for OnceStop {
        async fn start(&mut self, _ctx: &vertx_rs::EventLoopContext) -> Result<()> {
            Ok(())
        }
        async fn stop(&mut self, _ctx: &vertx_rs::StopContext) -> Result<()> {
            self.count.fetch_add(1, Ordering::SeqCst);
            self.started.take().unwrap().send(()).ok();
            self.release.take().unwrap().await.ok();
            Ok(())
        }
    }
    let count = Arc::new(AtomicUsize::new(0));
    let n = count.clone();
    let (tx, rx) = oneshot::channel();
    let (start, started) = oneshot::channel();
    let id = vertx
        .deploy(OnceStop {
            count: n,
            release: Some(rx),
            started: Some(start),
        })
        .await
        .unwrap();
    let a = id.clone();
    let first = tokio::spawn(async move { a.stop().await });
    started.await.unwrap();
    id.begin_stop();
    let second = id.wait_stopped();
    tokio::pin!(second);
    assert!(futures::poll!(&mut second).is_pending());
    tx.send(()).unwrap();
    first.await.unwrap().unwrap();
    second.await.unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 1);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn cancelled_close_waiter_does_not_cancel_cleanup(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    struct Gate(Option<oneshot::Receiver<()>>);
    impl Verticle for Gate {
        async fn start(&mut self, _ctx: &vertx_rs::EventLoopContext) -> Result<()> {
            Ok(())
        }
        async fn stop(&mut self, _ctx: &vertx_rs::StopContext) -> Result<()> {
            self.0.take().unwrap().await.ok();
            Ok(())
        }
    }
    let (tx, rx) = oneshot::channel();
    vertx.deploy(Gate(Some(rx))).await.unwrap();
    runtime.begin_close().unwrap();
    let close = runtime.wait_closed();
    assert!(vertx.is_work_admission_closed());
    drop(close);
    tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), runtime.wait_closed())
        .await
        .unwrap()
        .unwrap();
    assert!(vertx.is_work_admission_closed());
}

#[rstest]
#[tokio::test]
async fn blocking_admitted_during_stop_can_be_awaited_by_an_external_task(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    type Blocking = vertx_rs::task::JoinHandle<u32>;
    struct Retained {
        tx: Option<oneshot::Sender<Blocking>>,
        release: Option<oneshot::Receiver<()>>,
    }
    impl Verticle for Retained {
        async fn start(&mut self, _ctx: &vertx_rs::EventLoopContext) -> Result<()> {
            Ok(())
        }
        async fn stop(&mut self, ctx: &vertx_rs::StopContext) -> Result<()> {
            self.tx
                .take()
                .unwrap()
                .send(ctx.spawn_blocking(|| 42)?)
                .ok();
            self.release.take().unwrap().await.ok();
            Ok(())
        }
    }
    let (tx, rx) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let id = vertx
        .deploy(Retained {
            tx: Some(tx),
            release: Some(wait),
        })
        .await
        .unwrap();
    let shutdown = tokio::spawn(async move { id.stop().await });
    let blocking = rx.await.unwrap();
    assert_eq!(blocking.await.unwrap(), 42);
    release.send(()).unwrap();
    shutdown.await.unwrap().unwrap();
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn single_worker_stop_can_await_blocking_cleanup_in_the_shared_pool() {
    struct StopWorker(Option<oneshot::Sender<()>>);
    impl WorkerVerticle for StopWorker {
        async fn start(&mut self, _ctx: &vertx_rs::WorkerContext) -> Result<()> {
            Ok(())
        }
        async fn stop(&mut self, ctx: &vertx_rs::StopContext) -> Result<()> {
            let id = ExecutionInfo::current().unwrap().deployment_id;
            ctx.spawn_blocking(move || {
                assert!(matches!(
                    ExecutionInfo::current().map(|info| info.executor_thread),
                    Some(ExecutorThread::Worker)
                ));
                assert_eq!(ExecutionInfo::current().unwrap().deployment_id, id);
            })?
            .await?;
            assert_eq!(ExecutionInfo::current().unwrap().deployment_id, id);
            self.0.take().unwrap().send(()).ok();
            Ok(())
        }
    }
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let (done, finished) = oneshot::channel();
    vertx.deploy_worker(StopWorker(Some(done))).await.unwrap();
    runtime.close().await.unwrap();
    finished.await.unwrap();
}

#[tokio::test]
async fn deployment_log_panic_cannot_interrupt_shutdown() {
    if !super::support::in_test_subprocess(
        "shutdown::deployment_log_panic_cannot_interrupt_shutdown",
    ) {
        return;
    }
    use std::sync::atomic::AtomicBool;
    use tracing_subscriber::prelude::*;

    struct PanicOnce(Arc<AtomicBool>);
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for PanicOnce {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let meta = event.metadata();
            if meta.target() == "vertx_rs::diagnostics"
                && meta.fields().field("stage").is_some()
                && meta.fields().field("deployment_id").is_some()
                && self.0.swap(false, Ordering::SeqCst)
            {
                panic!("injected failure in deployment stage log");
            }
        }
    }
    struct Service(Arc<AtomicBool>);
    impl Verticle for Service {
        async fn start(&mut self, _: &vertx_rs::EventLoopContext) -> Result<()> {
            Ok(())
        }
        async fn stop(&mut self, _: &vertx_rs::StopContext) -> Result<()> {
            self.0.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    let armed = Arc::new(AtomicBool::new(false));
    let subscriber = tracing_subscriber::registry().with(PanicOnce(armed.clone()));
    let _guard = tracing::subscriber::set_default(subscriber);
    let runtime = runtime();
    let vertx = runtime.vertx();
    let stopped = Arc::new(AtomicBool::new(false));
    let _group = vertx.deploy(Service(stopped.clone())).await.unwrap();
    armed.store(true, Ordering::SeqCst);

    runtime.close().await.unwrap();
    assert!(!armed.load(Ordering::SeqCst), "fault was not injected");
    assert!(stopped.load(Ordering::SeqCst));
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!(
        snapshot.close_stage,
        vertx_rs::diagnostics::CloseStage::Closed
    );
    assert_eq!(snapshot.active_deployments, 0);
    assert_eq!(snapshot.active_tasks, 0);
}

#[tokio::test]
async fn disabled_close_branches_do_not_change_admission() {
    let runtime = runtime();
    const PING: RequestAddress<(), u32> = RequestAddress::new("keep-alive");
    let subscription = call_on_context(runtime.vertx(), |ctx| {
        ctx.vertx().event_bus().respond(&PING, |_| async { 42 })
    })
    .await
    .unwrap();
    let group = runtime
        .vertx()
        .deployer()
        .deploy_many(2, |_| local(|_| async { Ok(()) }))
        .await
        .unwrap();
    let deployment = runtime
        .vertx()
        .deploy(local(|_| async { Ok(()) }))
        .await
        .unwrap();
    let server = runtime
        .vertx()
        .serve_tcp_with_options(
            "127.0.0.1:0".parse().unwrap(),
            Default::default(),
            async |_| Ok(()),
        )
        .await
        .unwrap();
    tokio::select! {
        _ = std::future::ready(()) => (),
        _ = runtime.close(), if false => unreachable!(),
        _ = runtime.close_with_drain(std::slice::from_ref(&server),Duration::from_secs(1)), if false => unreachable!(),
        _ = subscription.unsubscribe(), if false => unreachable!(),
        _ = group.stop(), if false => unreachable!(),
        _ = deployment.stop(), if false => unreachable!(),
        _ = server.close(Duration::ZERO), if false => unreachable!(),
    }
    assert!(!runtime.vertx().is_work_admission_closed());
    assert_eq!(
        runtime
            .vertx()
            .event_bus()
            .request(&PING, ())
            .await
            .unwrap(),
        42
    );
    assert!(futures::poll!(Box::pin(group.wait_stopped())).is_pending());
    assert!(futures::poll!(Box::pin(deployment.wait_stopped())).is_pending());
    tokio::net::TcpStream::connect(server.local_addr())
        .await
        .unwrap();
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn abandoned_blocking_output_cannot_wait_for_its_own_worker_to_exit() {
    use futures::FutureExt;
    use std::mem::DropGuard;
    let build = || {
        VertxRuntime::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .build()
            .unwrap()
    };
    let runtime = Arc::new(build());
    let other = build();
    let other_wait = other.wait_closed();
    let owner = runtime.clone();
    let (release, wait) = std::sync::mpsc::channel();
    let (sent, checked) = oneshot::channel();
    let job = runtime
        .vertx()
        .spawn_blocking(move || {
            wait.recv().unwrap();
            DropGuard::new(owner, move |owner| {
                // Sending the discarded output drops it on the Worker after leaving Context.
                assert!(ExecutionInfo::current().is_none());
                for result in [
                    owner.wait_closed().now_or_never(),
                    owner.close().now_or_never(),
                    owner
                        .close_with_drain(&[], Duration::from_secs(1))
                        .now_or_never(),
                ] {
                    assert!(matches!(result, Some(Err(VertxError::WouldDeadlock))));
                }
                assert!(!owner.vertx().is_work_admission_closed());
                assert!(other_wait.now_or_never().is_none());
                owner.begin_close().unwrap();
                sent.send(()).unwrap();
            })
        })
        .unwrap();
    drop(job);
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), checked)
        .await
        .unwrap()
        .unwrap();
    runtime.wait_closed().await.unwrap();
    other.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn identical_root_cleanup_failures_retain_each_deployment_id(runtime: VertxRuntime) {
    struct Broken;
    impl Verticle for Broken {
        async fn start(&mut self, _: &vertx_rs::EventLoopContext) -> Result<()> {
            Ok(())
        }
        async fn stop(&mut self, _: &vertx_rs::StopContext) -> Result<()> {
            Err(VertxError::Other("cleanup".into()))
        }
    }
    let vertx = runtime.vertx();
    let batch = vertx
        .deployer()
        .name("same")
        .deploy_many(2, |_| Broken)
        .await
        .unwrap();
    let mut ids: std::collections::HashSet<_> = batch.iter().map(|d| d.id()).collect();
    let VertxError::CleanupFailed(errors) = runtime.close().await.unwrap_err() else {
        panic!("expected aggregated cleanup errors")
    };
    for error in errors {
        let VertxError::DeploymentCleanupFailed {
            deployment_id,
            cause,
        } = error
        else {
            panic!("expected a deployment ID")
        };
        assert!(ids.remove(&deployment_id));
        assert!(matches!(*cause, VertxError::Other(message) if message == "cleanup"));
    }
    assert!(ids.is_empty());
}
