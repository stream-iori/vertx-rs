//! Builder defaults and explicit overrides.

use super::support::{local, runtime, worker};
use rstest::rstest;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use vertx_rs::{
    VertxError, VertxRuntime,
    diagnostics::CloseStage,
    runtime::{CpuAffinity, ShutdownOptions},
};

fn parallelism() -> usize {
    std::thread::available_parallelism().map_or(1, usize::from)
}

fn default_event_loops() -> usize {
    if cfg!(target_os = "linux") {
        parallelism()
    } else {
        2 * parallelism()
    }
}

#[rstest]
#[case::default(VertxRuntime::builder(), default_event_loops(), 20)]
#[case::unbound(VertxRuntime::builder().event_loop_cpu_affinity(CpuAffinity::Disabled), 2 * parallelism(), 20)]
#[case::auto(VertxRuntime::builder().event_loop_cpu_affinity(CpuAffinity::Auto), default_event_loops(), 20)]
#[case::explicit(VertxRuntime::builder().event_loop_threads(3).worker_threads(4), 3, 4)]
#[tokio::test]
async fn fallible_builder_creates_a_closable_instance(
    #[case] builder: vertx_rs::runtime::VertxBuilder,
    #[case] event_loops: usize,
    #[case] workers: usize,
) {
    let runtime = builder.build().unwrap();
    let vertx = runtime.vertx();
    assert_eq!(vertx.event_loop_thread_count(), event_loops);
    assert_eq!(vertx.worker_thread_count(), workers);
    runtime.close().await.unwrap();
    assert_eq!(vertx.diagnostics_snapshot().close_stage, CloseStage::Closed);
}

#[rstest]
#[tokio::test]
async fn each_deploy_entry_can_start_one_member(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let local_factory = || local(|_| async { Ok(()) });
    let worker_factory = || worker(|_| async { Ok(()) });
    for member in [
        vertx.deploy(local_factory()).await,
        vertx.deploy_with_factory(local_factory).await,
        vertx.deploy_worker(worker_factory()).await,
    ] {
        member.unwrap().stop().await.unwrap();
    }
    for group in [
        vertx.deploy_many(1, move |_| local_factory()).await,
        vertx.deploy_workers(1, move |_| worker_factory()).await,
    ] {
        let group = group.unwrap();
        assert_eq!(group.len(), 1);
        assert_eq!(group.iter().count(), 1);
        group.stop().await.unwrap();
    }

    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn empty_batches_are_rejected_before_constructing_members(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let invoked = Arc::new(AtomicBool::new(false));
    let local_invoked = invoked.clone();
    let local_result = vertx
        .deploy_many(0, move |_| {
            local_invoked.store(true, Ordering::Relaxed);
            local(|_| async { Ok(()) })
        })
        .await;
    let worker_invoked = invoked.clone();
    let worker_result = vertx
        .deploy_workers(0, move |_| {
            worker_invoked.store(true, Ordering::Relaxed);
            worker(|_| async { Ok(()) })
        })
        .await;
    for result in [local_result, worker_result] {
        assert!(matches!(result, Err(VertxError::InvalidOptions(_))));
    }
    assert!(!invoked.load(Ordering::Relaxed));
    assert_eq!(vertx.diagnostics_snapshot().active_deployments, 0);
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn shutdown_defaults_allow_zero_task_drain_grace() {
    let options = ShutdownOptions::default();
    assert_eq!(options.task_drain_timeout, Duration::from_millis(500));
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .shutdown_options(ShutdownOptions {
            task_drain_timeout: Duration::ZERO,
        })
        .build()
        .unwrap();
    runtime.close().await.unwrap();
}
