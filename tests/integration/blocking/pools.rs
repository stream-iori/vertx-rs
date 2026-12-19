//! Capacity, isolation and lifetime of named blocking pools.
use super::super::support::{start_local, worker};
use rstest::rstest;
use std::sync::{Arc, Barrier, mpsc};
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::diagnostics::{ExecutionInfo, ExecutorThread};
use vertx_rs::eventbus::RequestAddress;
use vertx_rs::runtime::{BlockingExecutor, BlockingPoolOptions, VertxBuilder};
use vertx_rs::{EventLoopContext, Result, StopContext, Verticle, Vertx, VertxError};

const TIMEOUT: Duration = Duration::from_secs(5);

fn builder() -> VertxBuilder {
    Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .default_blocking_pool(BlockingPoolOptions::new(1, 1))
}

#[test]
fn validates_the_whole_configuration_before_startup() {
    let defaults = BlockingPoolOptions::default();
    assert_eq!(
        (defaults.threads(), defaults.max_tasks(), defaults.ordered()),
        (16, 128, false)
    );
    let one = BlockingPoolOptions::new(1, 1);
    for invalid in [
        builder().default_blocking_pool(BlockingPoolOptions::new(0, 1)),
        builder().blocking_pool("file", BlockingPoolOptions::new(2, 1)),
        builder().blocking_pool("   ", one),
        builder().blocking_pool("bad\0name", one),
        builder().blocking_pool("default", one),
        builder()
            .blocking_pool("file", one)
            .blocking_pool("file", one),
    ] {
        assert!(matches!(
            invalid.build(),
            Err(VertxError::InvalidOptions(_))
        ));
    }
}

#[tokio::test]
async fn saturated_default_pool_leaves_worker_requests_and_event_loop_timers_running() {
    const PING: RequestAddress<(), u32> = RequestAddress::new("ping");
    let vertx = builder().build().unwrap();
    vertx
        .deploy_worker(worker(|ctx| async move {
            ctx.vertx()
                .event_bus()
                .consumer(&PING)?
                .register(|request| request.reply(42))?;
            Ok(())
        }))
        .await
        .unwrap();
    let (started, ready) = oneshot::channel();
    let (release, wait) = mpsc::channel();
    let job = vertx
        .spawn_blocking(move || {
            started.send(()).unwrap();
            wait.recv_timeout(TIMEOUT).unwrap();
        })
        .unwrap();
    ready.await.unwrap();
    assert!(
        matches!(vertx.spawn_blocking(|| panic!("full")), Err(VertxError::Overloaded { pool, max_tasks: 1 }) if &*pool == "default")
    );
    let tick = vertx
        .spawn(async { tokio::time::sleep(Duration::from_millis(1)).await })
        .unwrap();
    let bus = vertx.event_bus();
    let (heartbeat, answer) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(tick, bus.request(&PING, ()))
    })
    .await
    .unwrap();
    heartbeat.unwrap();
    assert_eq!(answer.unwrap(), 42);
    release.send(()).unwrap();
    job.await.unwrap();
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn ordered_capacity_and_progress_are_local_to_each_pool() {
    let ordered = BlockingPoolOptions::new(2, 2).with_ordered(true);
    let vertx = builder()
        .blocking_pool("file", ordered)
        .blocking_pool("probe", ordered)
        .build()
        .unwrap();
    let ctx = vertx.new_context().unwrap();
    assert!(
        matches!(ctx.blocking_executor("File"), Err(VertxError::BlockingPoolNotFound { name }) if &*name == "File")
    );
    let files = ctx.blocking_executor("file").unwrap();
    let probes = ctx.blocking_executor("probe").unwrap();
    let (started, ready) = oneshot::channel();
    let (release, wait) = mpsc::channel();
    let first = files
        .spawn(move || {
            started.send(()).unwrap();
            wait.recv_timeout(TIMEOUT).unwrap();
        })
        .unwrap();
    ready.await.unwrap();
    // A different Context can use the spare thread in the same ordered pool.
    let other_ctx = vertx.new_context().unwrap();
    let other_files = other_ctx.blocking_executor("file").unwrap();
    let independent = other_files
        .spawn(|| ExecutionInfo::current().unwrap().context_id)
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), independent)
            .await
            .unwrap()
            .unwrap(),
        other_ctx.id()
    );
    // The second file job must wait despite a spare thread and a fresh binding.
    let second = ctx.blocking_executor("file").unwrap().spawn(|| 2).unwrap();
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!(
        (
            snapshot.running_blocking_tasks,
            snapshot.waiting_blocking_tasks
        ),
        (1, 1)
    );
    assert!(
        matches!(other_files.spawn(|| ()), Err(VertxError::Overloaded { pool, max_tasks: 2 }) if &*pool == "file")
    );
    let probe = probes.spawn(|| ExecutionInfo::current().unwrap()).unwrap();
    let info = tokio::time::timeout(Duration::from_secs(2), probe)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(info.context_id, ctx.id());
    assert_eq!(info.executor_thread, ExecutorThread::Blocking);
    ctx.spawn_blocking(|| ()).unwrap().await.unwrap();
    release.send(()).unwrap();
    first.await.unwrap();
    assert_eq!(second.await.unwrap(), 2);
    assert_eq!(files.spawn(|| 3).unwrap().await.unwrap(), 3);
    vertx.close().await.unwrap();
    assert!(matches!(probes.spawn(|| ()), Err(VertxError::VertxClosed)));
}

#[tokio::test]
async fn a_single_thread_can_wait_for_another_pool_of_the_same_context() {
    let one = BlockingPoolOptions::new(1, 2).with_ordered(true);
    let vertx = builder()
        .blocking_pool("a", one)
        .blocking_pool("b", one)
        .build()
        .unwrap();
    let ctx = vertx.new_context().unwrap();
    let a = ctx.blocking_executor("a").unwrap();
    let b = ctx.blocking_executor("b").unwrap();
    let result = a
        .spawn(move || futures::executor::block_on(b.spawn(|| 42).unwrap()))
        .unwrap();
    assert_eq!(
        tokio::time::timeout(TIMEOUT, result)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        42
    );
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn a_discarded_result_cannot_join_the_next_job_in_its_lane() {
    use futures::FutureExt;
    use vertx_rs::task::JoinError;

    let vertx = builder()
        .blocking_pool("file", BlockingPoolOptions::new(2, 2).with_ordered(true))
        .build()
        .unwrap();
    let files = vertx
        .new_context()
        .unwrap()
        .blocking_executor("file")
        .unwrap();
    let nested = files.clone();
    let (release, wait) = mpsc::channel();
    let (report, observed) = oneshot::channel();
    let task = files
        .spawn(move || {
            wait.recv_timeout(TIMEOUT).unwrap();
            std::mem::DropGuard::new(nested, |pool| {
                let next = pool.spawn(|| ()).unwrap();
                // Poll once so a regression fails the assertion instead of hanging.
                report.send(next.now_or_never()).unwrap();
            })
        })
        .unwrap();
    drop(task);
    release.send(()).unwrap();
    assert!(matches!(
        observed.await.unwrap(),
        Some(Err(JoinError::WouldDeadlock))
    ));
    vertx.close().await.unwrap();
}

#[rstest]
#[case::parallel(false)]
#[case::ordered(true)]
#[tokio::test]
async fn concurrent_submitters_cannot_exceed_capacity(#[case] ordered: bool) {
    const LIMIT: usize = 6;
    const PRODUCERS: usize = 16;
    let pool = BlockingPoolOptions::new(2, LIMIT).with_ordered(ordered);
    let vertx = builder().blocking_pool("busy", pool).build().unwrap();
    let busy = vertx
        .new_context()
        .unwrap()
        .blocking_executor("busy")
        .unwrap();
    let barrier = Arc::new(Barrier::new(PRODUCERS));
    let (release, wait) = tokio::sync::watch::channel(false);
    let accepted = std::thread::scope(|threads| {
        let mut producers = Vec::new();
        for _ in 0..PRODUCERS {
            let busy = busy.clone();
            let barrier = barrier.clone();
            let mut wait = wait.clone();
            producers.push(threads.spawn(move || {
                barrier.wait();
                busy.spawn(move || {
                    futures::executor::block_on(wait.wait_for(|released| *released)).unwrap();
                })
            }));
        }
        producers
            .into_iter()
            .filter_map(|producer| match producer.join().unwrap() {
                Ok(job) => Some(job),
                Err(VertxError::Overloaded {
                    max_tasks: LIMIT, ..
                }) => None,
                Err(error) => panic!("unexpected submission failure {error}"),
            })
            .collect::<Vec<_>>()
    });
    assert_eq!(accepted.len(), LIMIT);
    release.send(true).unwrap();
    for job in accepted {
        job.await.unwrap();
    }
    busy.spawn(|| ()).unwrap().await.unwrap();
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn detached_work_and_panics_release_capacity_only_after_execution() {
    let vertx = builder().exception_handler(|_| {}).build().unwrap();
    let (started, ready) = oneshot::channel();
    let (release, wait) = mpsc::channel();
    drop(
        vertx
            .spawn_blocking(move || {
                started.send(()).unwrap();
                wait.recv_timeout(TIMEOUT).unwrap();
            })
            .unwrap(),
    );
    ready.await.unwrap();
    assert!(matches!(
        vertx.spawn_blocking(|| ()),
        Err(VertxError::Overloaded { .. })
    ));
    release.send(()).unwrap();
    tokio::time::timeout(TIMEOUT, async {
        loop {
            match vertx.spawn_blocking(|| panic!("release on unwind")) {
                Err(VertxError::Overloaded { .. }) => tokio::task::yield_now().await,
                Ok(job) => {
                    assert!(job.await.unwrap_err().is_panic());
                    break;
                }
                Err(error) => panic!("unexpected submission failure {error}"),
            }
        }
    })
    .await
    .unwrap();
    vertx.spawn_blocking(|| ()).unwrap().await.unwrap();
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn a_deployment_binding_can_cross_threads_but_cannot_outlive_its_owner() {
    let vertx = builder()
        .blocking_pool("file", BlockingPoolOptions::new(1, 4))
        .build()
        .unwrap();
    let (owner, files) =
        start_local(&vertx, |ctx| async move { ctx.blocking_executor("file") }).await;
    let other = files.clone();
    let job = std::thread::spawn(move || other.spawn(|| ExecutionInfo::current().unwrap()))
        .join()
        .unwrap()
        .unwrap();
    assert_eq!(job.await.unwrap().deployment_id, Some(owner.id()));
    owner.stop().await.unwrap();
    assert!(
        matches!(files.spawn(|| ()), Err(VertxError::DeploymentUnavailable(id)) if id == owner.id())
    );
    vertx.close().await.unwrap();
}

struct Flush {
    ordinary: Option<BlockingExecutor>,
    report: Option<oneshot::Sender<BlockingExecutor>>,
}

impl Verticle for Flush {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        self.ordinary = Some(ctx.blocking_executor("file")?);
        Ok(())
    }

    async fn stop(&mut self, ctx: &StopContext) -> Result<()> {
        assert!(self.ordinary.as_ref().unwrap().spawn(|| ()).is_err());
        let files = ctx.blocking_executor("file")?;
        let retained = files.clone();
        self.report.take().unwrap().send(retained).ok().unwrap();
        tokio::task::yield_now().await;
        let id = ctx.id();
        files
            .spawn(move || assert_eq!(ExecutionInfo::current().unwrap().context_id, id))?
            .await?;
        Ok(())
    }
}

#[tokio::test]
async fn stop_can_select_a_pool_but_cannot_export_its_privileges() {
    let vertx = builder()
        .blocking_pool("file", BlockingPoolOptions::new(1, 1))
        .build()
        .unwrap();
    let (report, binding) = oneshot::channel();
    vertx
        .deploy(Flush {
            ordinary: None,
            report: Some(report),
        })
        .await
        .unwrap();
    vertx.begin_close().unwrap();
    let retained = binding.await.unwrap();
    assert!(retained.spawn(|| ()).is_err());
    vertx.wait_closed().await.unwrap();
    assert!(retained.spawn(|| ()).is_err());
}

#[tokio::test]
async fn overloaded_stop_is_reported_and_does_not_block_framework_shutdown() {
    struct BusyStop;
    impl Verticle for BusyStop {
        async fn start(&mut self, _: &EventLoopContext) -> Result<()> {
            Ok(())
        }

        async fn stop(&mut self, ctx: &StopContext) -> Result<()> {
            ctx.spawn_blocking(|| panic!("must be rejected"))?.await?;
            Ok(())
        }
    }
    let vertx = builder().exception_handler(|_| {}).build().unwrap();
    let deployment = vertx.deploy(BusyStop).await.unwrap();
    let (entered, ready) = oneshot::channel();
    let (release, wait) = mpsc::channel();
    let job = vertx
        .spawn_blocking(move || {
            entered.send(()).unwrap();
            wait.recv_timeout(TIMEOUT).unwrap();
        })
        .unwrap();
    ready.await.unwrap();
    vertx.begin_close().unwrap();
    let stopped = tokio::time::timeout(Duration::from_secs(2), deployment.wait_stopped())
        .await
        .unwrap();
    assert!(matches!(
        stopped,
        Err(VertxError::Overloaded { max_tasks: 1, .. })
    ));
    release.send(()).unwrap();
    job.await.unwrap();
    let result = vertx.wait_closed().await;
    assert!(
        matches!(result, Err(VertxError::CleanupFailed(errors)) if matches!(errors.as_slice(),
        [VertxError::DeploymentCleanupFailed { cause, .. }] if matches!(**cause, VertxError::Overloaded { .. })))
    );
    assert_eq!(vertx.diagnostics_snapshot().active_tasks, 0);
}
