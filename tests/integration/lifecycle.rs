//! Deployment readiness, rollback, cancellation and resource ownership.

use super::support::{Local, capture, capture_worker, echo, local, runtime, worker};
use rstest::rstest;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll};
use tokio::sync::oneshot;
use vertx_rs::{
    Result, Verticle, VertxError, VertxRuntime, WorkerVerticle, deployment::DeploymentId,
    diagnostics::ExecutionInfo, eventbus::MessageAddress, eventbus::RequestAddress,
    eventbus::Subscription,
};

const CALLBACK_FAULT: MessageAddress<()> = MessageAddress::new("callback_fault");

#[derive(Clone, Copy)]
enum Fault {
    StartConstruction,
    StartDrop,
    StopConstruction,
    StopDrop,
}

struct ReadyCallback {
    execution: ExecutionInfo,
    drop_panic: Option<&'static str>,
}

impl Future for ReadyCallback {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, _: &mut TaskContext<'_>) -> Poll<Result<()>> {
        assert_eq!(ExecutionInfo::current(), Some(self.execution));
        Poll::Ready(Ok(()))
    }
}

impl Drop for ReadyCallback {
    fn drop(&mut self) {
        assert_eq!(ExecutionInfo::current(), Some(self.execution));
        if let Some(message) = self.drop_panic {
            panic!("{message}");
        }
    }
}

struct CallbackFault {
    fault: Fault,
    handler: Option<Subscription>,
    stops: Arc<AtomicUsize>,
}

impl CallbackFault {
    fn start_callback(&mut self, handler: Subscription) -> ReadyCallback {
        let execution = ExecutionInfo::current().unwrap();
        self.handler = Some(handler);
        assert!(
            !matches!(self.fault, Fault::StartConstruction),
            "start construction"
        );
        ReadyCallback {
            execution,
            drop_panic: matches!(self.fault, Fault::StartDrop).then_some("start future destructor"),
        }
    }

    fn stop_callback(&mut self) -> ReadyCallback {
        let execution = ExecutionInfo::current().unwrap();
        self.stops.fetch_add(1, Ordering::SeqCst);
        assert!(
            !matches!(self.fault, Fault::StopConstruction),
            "stop construction"
        );
        ReadyCallback {
            execution,
            drop_panic: matches!(self.fault, Fault::StopDrop).then_some("stop future destructor"),
        }
    }
}

impl Verticle for CallbackFault {
    fn start(&mut self, ctx: &vertx_rs::EventLoopContext) -> impl Future<Output = Result<()>> {
        self.start_callback(
            ctx.vertx()
                .event_bus()
                .on_message(&CALLBACK_FAULT, |_| Ok(()))
                .unwrap(),
        )
    }

    fn stop(&mut self, _ctx: &vertx_rs::StopContext) -> impl Future<Output = Result<()>> {
        self.stop_callback()
    }
}

impl WorkerVerticle for CallbackFault {
    fn start(&mut self, ctx: &vertx_rs::WorkerContext) -> impl Future<Output = Result<()>> + Send {
        self.start_callback(
            ctx.vertx()
                .event_bus()
                .on_message(&CALLBACK_FAULT, |_| Ok(()))
                .unwrap(),
        )
    }

    fn stop(&mut self, _ctx: &vertx_rs::StopContext) -> impl Future<Output = Result<()>> + Send {
        self.stop_callback()
    }
}

#[rstest]
#[case::start_construction(Fault::StartConstruction, "start construction", 0, false)]
#[case::batch_start_drop(Fault::StartDrop, "start future destructor", 0, true)]
#[case::batch_stop_construction(Fault::StopConstruction, "stop construction", 1, true)]
#[case::stop_drop(Fault::StopDrop, "stop future destructor", 1, false)]
#[tokio::test]
async fn lifecycle_contains_panics_outside_future_poll(
    runtime: VertxRuntime,
    #[case] fault: Fault,
    #[case] message: &str,
    #[case] expected_stops: usize,
    #[case] batch: bool,
    #[values(false, true)] worker: bool,
) {
    let vertx = runtime.vertx();
    let stops = Arc::new(AtomicUsize::new(0));
    let count = stops.clone();
    let factory = move || CallbackFault {
        fault,
        handler: None,
        stops: count.clone(),
    };
    let deployment = match (worker, batch) {
        (false, false) => vertx.deploy(factory()).await,
        (true, false) => vertx.deploy_worker(factory()).await,
        (false, true) => vertx
            .deployer()
            .deploy_many(1, move |_| factory())
            .await
            .map(|g| g.members()[0].clone()),
        (true, true) => vertx
            .deployer()
            .deploy_workers(1, move |_| factory())
            .await
            .map(|g| g.members()[0].clone()),
    };
    let result = match deployment {
        Ok(deployment) => deployment.stop().await,
        Err(VertxError::BatchDeploymentFailed { cause, rollback }) if batch => {
            assert!(rollback.is_empty());
            Err(*cause)
        }
        Err(error) if !batch => Err(error),
        Err(error) => panic!("expected batch startup failure, got {error:?}"),
    };
    assert!(matches!(result, Err(VertxError::Panic(actual)) if actual == message));
    assert_eq!(stops.load(Ordering::SeqCst), expected_stops);
    assert_eq!(vertx.diagnostics_snapshot().active_deployments, 0);
    assert!(matches!(
        vertx.event_bus().send(&CALLBACK_FAULT, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    runtime.close().await.unwrap();
    assert_eq!(vertx.diagnostics_snapshot().failed_tasks, 1);
}

#[rstest]
#[case::foreign_deployment(false)]
#[case::own_live_deployment(true)]
#[tokio::test]
async fn a_live_start_reports_deployment_terminated_as_failure(#[case] own: bool) {
    let (runtime, mut reports) = super::support::reporting_runtime();
    let vertx = runtime.vertx();
    let (foreign, _) = capture(vertx).await;
    foreign.stop().await.unwrap();
    let foreign = foreign.id();
    let result = vertx
        .deploy(local(move |ctx| async move {
            let id = if own {
                ctx.deployment().unwrap().id()
            } else {
                foreign
            };
            Err(VertxError::DeploymentUnavailable(id))
        }))
        .await;
    assert!(matches!(result, Err(VertxError::DeploymentUnavailable(id)) if (id != foreign) == own));
    runtime.close().await.unwrap();
    let (info, error) = reports.try_recv().unwrap();
    assert!(
        matches!(error, VertxError::DeploymentUnavailable(id) if (Some(id) == info.deployment_id) == own)
    );
    assert!(reports.try_recv().is_err());
    assert_eq!(vertx.diagnostics_snapshot().failed_tasks, 1);
}

struct Lifecycle {
    started: Arc<AtomicUsize>,
    stopped: Arc<AtomicUsize>,
}
impl Verticle for Lifecycle {
    async fn start(&mut self, _ctx: &vertx_rs::EventLoopContext) -> Result<()> {
        tokio::task::yield_now().await;
        self.started.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn stop(&mut self, _ctx: &vertx_rs::StopContext) -> Result<()> {
        self.stopped.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[rstest]
#[tokio::test]
async fn deploy_starts_an_existing_verticle_and_undeploy_stops_it(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let started = Arc::new(AtomicUsize::new(0));
    let stopped = Arc::new(AtomicUsize::new(0));
    let (a, b) = (started.clone(), stopped.clone());
    let id = vertx
        .deploy(Lifecycle {
            started: a,
            stopped: b,
        })
        .await
        .unwrap();
    assert_eq!(started.load(Ordering::SeqCst), 1);
    assert_eq!(stopped.load(Ordering::SeqCst), 0);
    id.stop().await.unwrap();
    assert_eq!(stopped.load(Ordering::SeqCst), 1);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn stopped_deployment_retains_its_completion(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let (deployment, _) = capture(vertx).await;
    deployment.begin_stop();
    let stopped = deployment.wait_stopped();
    drop(stopped);
    deployment.stop().await.unwrap();
    deployment.wait_stopped().await.unwrap();
    runtime.close().await.unwrap();
    deployment.wait_stopped().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn undeploy_aborts_misbehaving_child(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let (tx, rx) = oneshot::channel();
    let id = vertx
        .deploy(local(move |ctx| async move {
            let (entered, started) = oneshot::channel();
            let handle = ctx.spawn(async move {
                entered.send(()).ok();
                std::future::pending::<()>().await;
            })?;
            // This test requires an already-running, non-cooperative child.
            started.await.unwrap();
            tx.send(handle).ok();
            Ok(())
        }))
        .await
        .unwrap();
    let child = rx.await.unwrap();
    id.stop().await.unwrap();
    assert!(matches!(
        child.await,
        Err(vertx_rs::task::JoinError::Cancelled)
    ));
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn undeploy_unregisters_bound_consumers(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const ECHO: RequestAddress<String, String> = RequestAddress::new("echo");
    let id = echo(vertx, &ECHO).await;
    assert_eq!(
        vertx
            .event_bus()
            .request(&ECHO, "hi".to_owned())
            .await
            .unwrap(),
        "hi"
    );
    id.stop().await.unwrap();
    assert!(matches!(
        vertx.event_bus().request(&ECHO, "x".to_owned()).await,
        Err(VertxError::NoConsumer(_))
    ));
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn deploy_many_passes_member_indexes_and_supports_shared_config(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const CONFIGURED: RequestAddress<String, String> = RequestAddress::new("configured");
    let prefix = Arc::new("P".to_owned());
    let (started, mut indexes) = tokio::sync::mpsc::unbounded_channel();
    let ids = vertx
        .deployer()
        .deploy_many(3, move |index| {
            let prefix = prefix.clone();
            let started = started.clone();
            local(move |ctx| async move {
                ctx.vertx()
                    .event_bus()
                    .on_request(&CONFIGURED, move |env| {
                        let body = format!("{}:{}", prefix, env.body());
                        env.reply(body)
                    })?;
                started.send(index).unwrap();
                Ok(())
            })
        })
        .await
        .unwrap();
    assert_eq!(ids.members().len(), 3);
    for index in 0..3 {
        assert_eq!(indexes.try_recv().unwrap(), index);
    }
    for _ in 0..6 {
        assert_eq!(
            vertx
                .event_bus()
                .request(&CONFIGURED, "x".to_owned())
                .await
                .unwrap(),
            "P:x"
        );
    }
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn start_failure_and_factory_panic_clean_resources(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const FAILED: MessageAddress<()> = MessageAddress::new("failed");
    const PANIC: MessageAddress<()> = MessageAddress::new("panic");
    let result = vertx
        .deploy(local(|ctx| async move {
            ctx.vertx().event_bus().on_message(&FAILED, |_| Ok(()))?;
            Err(VertxError::DeploymentStartFailed("expected".into()))
        }))
        .await;
    assert!(matches!(result, Err(VertxError::DeploymentStartFailed(_))));
    assert!(matches!(
        vertx.event_bus().send(&FAILED, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    let result = vertx
        .deployer().deploy_with_factory::<_, Local<fn(vertx_rs::EventLoopContext) -> std::future::Ready<Result<()>>>>(
            move || {
                let _c = vertx_rs::EventLoopContext::try_current()
                    .unwrap().vertx().event_bus().on_message(&PANIC, |_| Ok(()))
                    .unwrap();
                panic!("factory panic")
            },
        )
        .await;
    assert!(matches!(result, Err(VertxError::Panic(_))));
    assert!(matches!(
        vertx.event_bus().send(&PANIC, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    runtime.close().await.unwrap();
}

#[rstest]
#[case::event_loop(false)]
#[case::worker(true)]
#[tokio::test]
async fn start_panic_skips_stop_and_drops_before_deploy_returns(#[case] worker: bool) {
    struct PanicStart {
        stopped: Arc<AtomicBool>,
        dropped: Arc<AtomicBool>,
    }
    impl Verticle for PanicStart {
        async fn start(&mut self, _ctx: &vertx_rs::EventLoopContext) -> Result<()> {
            panic!("start panicked");
        }

        async fn stop(&mut self, _ctx: &vertx_rs::StopContext) -> Result<()> {
            self.stopped.store(true, Ordering::SeqCst);
            Ok(())
        }
    }
    impl WorkerVerticle for PanicStart {
        async fn start(&mut self, _ctx: &vertx_rs::WorkerContext) -> Result<()> {
            panic!("start panicked");
        }

        async fn stop(&mut self, _ctx: &vertx_rs::StopContext) -> Result<()> {
            self.stopped.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    impl Drop for PanicStart {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let stopped = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let verticle = PanicStart {
        stopped: stopped.clone(),
        dropped: dropped.clone(),
    };
    let result = if worker {
        vertx.deploy_worker(verticle).await
    } else {
        vertx.deploy(verticle).await
    };
    assert!(matches!(result, Err(VertxError::Panic(message)) if message == "start panicked"));
    assert!(!stopped.load(Ordering::SeqCst));
    assert!(dropped.load(Ordering::SeqCst));

    // The next start on the same executor follows the failed driver's final poll.
    if worker {
        capture_worker(vertx).await;
    } else {
        capture(vertx).await;
    }
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn cancellation_of_pending_deploy_cleans_startup(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const STARTUP: MessageAddress<()> = MessageAddress::new("startup");
    let (tx, rx) = oneshot::channel();
    let task_vertx = vertx.clone();
    let deploy = tokio::spawn(async move {
        task_vertx
            .deploy(local(move |ctx| async move {
                ctx.vertx().event_bus().on_message(&STARTUP, |_| Ok(()))?;
                tx.send(ctx.deployment().unwrap()).ok();
                std::future::pending::<Result<()>>().await
            }))
            .await
    });
    let ctx = rx.await.unwrap();
    deploy.abort();
    assert!(deploy.await.unwrap_err().is_cancelled());
    runtime.close().await.unwrap();
    ctx.wait_stopped().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn multi_instance_failure_rolls_back_successful_instances(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const GROUP: MessageAddress<()> = MessageAddress::new("group");
    struct Instance {
        index: usize,
        second_stopping: Arc<tokio::sync::Notify>,
        started: Arc<Mutex<Vec<DeploymentId>>>,
    }
    impl Verticle for Instance {
        async fn start(&mut self, ctx: &vertx_rs::EventLoopContext) -> Result<()> {
            if self.index == 2 {
                return Err(VertxError::DeploymentStartFailed("third instance".into()));
            }
            self.started
                .lock()
                .unwrap()
                .push(ctx.deployment().unwrap().id());
            ctx.vertx().event_bus().on_message(&GROUP, |_| Ok(()))?;
            Ok(())
        }

        async fn stop(&mut self, _ctx: &vertx_rs::StopContext) -> Result<()> {
            match self.index {
                0 => self.second_stopping.notified().await,
                1 => {
                    self.second_stopping.notify_one();
                    return Err(VertxError::Other("second instance cleanup".into()));
                }
                _ => {}
            }
            Ok(())
        }
    }

    let count = Arc::new(AtomicUsize::new(0));
    let created = count.clone();
    let second_stopping = Arc::new(tokio::sync::Notify::new());
    let started = Arc::new(Mutex::new(Vec::new()));
    let recorded = started.clone();
    let result = vertx
        .deployer()
        .deploy_many(4, move |index| {
            created.fetch_add(1, Ordering::SeqCst);
            Instance {
                index,
                second_stopping: second_stopping.clone(),
                started: recorded.clone(),
            }
        })
        .await;
    let Err(VertxError::BatchDeploymentFailed { cause, rollback }) = result else {
        panic!("expected startup and rollback errors, got {result:?}");
    };
    assert!(
        matches!(*cause, VertxError::DeploymentStartFailed(message) if message == "third instance")
    );
    let failed_cleanup = started.lock().unwrap()[1];
    assert!(matches!(
        rollback.as_slice(),
        [VertxError::DeploymentCleanupFailed { deployment_id, cause }]
            if *deployment_id == failed_cleanup
                && matches!(cause.as_ref(), VertxError::Other(message) if message == "second instance cleanup")
    ));
    assert_eq!(count.load(Ordering::SeqCst), 3);
    assert!(matches!(
        vertx.event_bus().send(&GROUP, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn undeploy_waits_for_inflight_message_to_be_dropped(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const HANG: MessageAddress<()> = MessageAddress::new("hang");
    let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
    let dropped = Arc::new(AtomicUsize::new(0));
    let d = dropped.clone();
    struct OnDrop(Arc<AtomicUsize>);
    impl Drop for OnDrop {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
            assert!(ExecutionInfo::current().is_some());
        }
    }
    let id = vertx
        .deploy(local(move |ctx| async move {
            ctx.vertx()
                .event_bus()
                .consumer(&HANG)?
                .max_concurrency(2)
                .register(move |_| {
                    let started = started_tx.clone();
                    let drops = d.clone();
                    async move {
                        let _guard = OnDrop(drops);
                        started.send(()).ok();
                        std::future::pending::<Result<()>>().await
                    }
                })?;
            Ok(())
        }))
        .await
        .unwrap();
    vertx.event_bus().send(&HANG, ()).await.unwrap();
    vertx.event_bus().send(&HANG, ()).await.unwrap();
    for _ in 0..2 {
        tokio::time::timeout(std::time::Duration::from_secs(2), started_rx.recv())
            .await
            .unwrap()
            .unwrap();
    }
    id.stop().await.unwrap();
    assert_eq!(dropped.load(Ordering::SeqCst), 2);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn worker_failed_start_waits_for_its_resource_cleanup(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const WORKER_START: MessageAddress<()> = MessageAddress::new("worker-start");
    let result = vertx
        .deploy_worker(worker(|ctx| async move {
            ctx.vertx()
                .event_bus()
                .on_message(&WORKER_START, |_| Ok(()))?;
            Err(VertxError::DeploymentStartFailed(
                "worker startup failed".into(),
            ))
        }))
        .await;
    assert!(matches!(result, Err(VertxError::DeploymentStartFailed(_))));
    assert!(matches!(
        vertx.event_bus().send(&WORKER_START, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn cancelling_multi_instance_deploy_rolls_back_prior_instances(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const CANCEL_GROUP: MessageAddress<()> = MessageAddress::new("cancel-group");
    struct Instance {
        index: usize,
        pending: Option<oneshot::Sender<()>>,
        stopped: tokio::sync::mpsc::UnboundedSender<usize>,
    }
    impl Verticle for Instance {
        async fn start(&mut self, ctx: &vertx_rs::EventLoopContext) -> Result<()> {
            ctx.vertx()
                .event_bus()
                .on_message(&CANCEL_GROUP, |_| Ok(()))?;
            if let Some(pending) = self.pending.take() {
                pending.send(()).unwrap();
                std::future::pending::<()>().await;
            }
            Ok(())
        }

        async fn stop(&mut self, _ctx: &vertx_rs::StopContext) -> Result<()> {
            self.stopped.send(self.index).unwrap();
            Ok(())
        }
    }

    let (pending, started) = oneshot::channel();
    let pending = Mutex::new(Some(pending));
    let (stopped, mut exits) = tokio::sync::mpsc::unbounded_channel();
    let task_vertx = vertx.clone();
    let future = tokio::spawn(async move {
        task_vertx
            .deployer()
            .deploy_many(3, move |index| Instance {
                index,
                pending: if index == 1 {
                    pending.lock().unwrap().take()
                } else {
                    None
                },
                stopped: stopped.clone(),
            })
            .await
    });
    started.await.unwrap();
    future.abort();
    assert!(future.await.unwrap_err().is_cancelled());
    let mut stopped = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        [exits.recv().await.unwrap(), exits.recv().await.unwrap()]
    })
    .await
    .unwrap();
    stopped.sort_unstable();
    assert_eq!(stopped, [0, 1]);
    assert!(matches!(
        vertx.event_bus().send(&CANCEL_GROUP, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn batch_start_failure_preserves_the_cause_for_any_size(
    runtime: VertxRuntime,
    #[values(1, 2)] count: usize,
    #[values(false, true)] use_workers: bool,
) {
    let vertx = runtime.vertx();
    let start = move |index| {
        if index + 1 == count {
            Err(VertxError::Other("startup rejected".into()))
        } else {
            Ok(())
        }
    };
    let result = if use_workers {
        vertx
            .deployer()
            .deploy_workers(count, move |index| {
                worker(move |_| async move { start(index) })
            })
            .await
    } else {
        vertx
            .deployer()
            .deploy_many(count, move |index| {
                local(move |_| async move { start(index) })
            })
            .await
    };
    let Err(VertxError::BatchDeploymentFailed { cause, rollback }) = result else {
        panic!("unexpected batch result: {result:?}");
    };
    assert!(matches!(*cause, VertxError::Other(ref message) if message == "startup rejected"));
    assert!(rollback.is_empty());
    assert_eq!(vertx.diagnostics_snapshot().active_deployments, 0);
    runtime.close().await.unwrap();
}
