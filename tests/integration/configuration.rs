//! Builder defaults and explicit overrides.

use super::support::{local, vertx, worker};
use rstest::rstest;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use vertx_rs::diagnostics::CloseStage;
use vertx_rs::runtime::{CpuAffinity, ShutdownOptions};
use vertx_rs::{Vertx, VertxError};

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
#[case::default(Vertx::builder(), default_event_loops(), 4)]
#[case::unbound(Vertx::builder().event_loop_cpu_affinity(CpuAffinity::Disabled), 2 * parallelism(), 4)]
#[case::auto(Vertx::builder().event_loop_cpu_affinity(CpuAffinity::Auto), default_event_loops(), 4)]
#[case::explicit(Vertx::builder().event_loop_threads(3).worker_threads(4), 3, 4)]
#[tokio::test]
async fn fallible_builder_creates_a_closable_instance(
    #[case] builder: vertx_rs::runtime::VertxBuilder,
    #[case] event_loops: usize,
    #[case] workers: usize,
) {
    let vertx = builder.build().unwrap();
    assert_eq!(vertx.event_loop_thread_count(), event_loops);
    assert_eq!(vertx.worker_thread_count(), workers);
    vertx.close().await.unwrap();
    assert_eq!(vertx.diagnostics_snapshot().close_stage, CloseStage::Closed);
}

#[rstest]
#[tokio::test]
async fn each_deploy_entry_can_start_one_member(vertx: Vertx) {
    let local_factory = || local(|_| async { Ok(()) });
    let worker_factory = || worker(|_| async { Ok(()) });
    for member in [
        vertx.deploy(local_factory()).await,
        vertx
            .deployment_builder()
            .deploy_with_factory(local_factory)
            .await,
        vertx.deploy_worker(worker_factory()).await,
    ] {
        member.unwrap().stop().await.unwrap();
    }
    for group in [
        vertx
            .deployment_builder()
            .deploy_many(1, move |_| local_factory())
            .await,
        vertx
            .deployment_builder()
            .deploy_many_workers(1, move |_| worker_factory())
            .await,
    ] {
        let group = group.unwrap();
        assert_eq!(group.len(), 1);
        assert_eq!(group.iter().count(), 1);
        group.stop().await.unwrap();
    }

    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn empty_batches_are_rejected_before_constructing_members(vertx: Vertx) {
    let invoked = Arc::new(AtomicBool::new(false));
    let local_invoked = invoked.clone();
    let local_result = vertx
        .deployment_builder()
        .deploy_many(0, move |_| {
            local_invoked.store(true, Ordering::Relaxed);
            local(|_| async { Ok(()) })
        })
        .await;
    let worker_invoked = invoked.clone();
    let worker_result = vertx
        .deployment_builder()
        .deploy_many_workers(0, move |_| {
            worker_invoked.store(true, Ordering::Relaxed);
            worker(|_| async { Ok(()) })
        })
        .await;
    for result in [local_result, worker_result] {
        assert!(matches!(result, Err(VertxError::InvalidOptions(_))));
    }
    assert!(!invoked.load(Ordering::Relaxed));
    assert_eq!(vertx.diagnostics_snapshot().active_deployments, 0);
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn shutdown_defaults_allow_zero_task_drain_timeout() {
    let options = ShutdownOptions::default();
    assert_eq!(options.task_drain_timeout(), Duration::from_millis(500));
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .shutdown_options(ShutdownOptions::default().with_task_drain_timeout(Duration::ZERO))
        .build()
        .unwrap();
    vertx.close().await.unwrap();
}

#[test]
fn option_accessors_reflect_defaults_and_overrides() {
    use vertx_rs::diagnostics::DiagnosticsOptions;
    use vertx_rs::stream::PipeOptions;

    let defaults = DiagnosticsOptions::default();
    assert!(defaults.enabled());
    assert!(!defaults.task_details());
    assert!(!defaults.queue_details());
    assert!(!defaults.task_spans());
    assert_eq!(defaults.event_loop_threshold(), Duration::from_secs(2));
    assert_eq!(defaults.worker_threshold(), Duration::from_secs(60));
    assert_eq!(
        defaults.blocked_thread_check_interval(),
        Some(Duration::from_secs(1))
    );
    let configured = defaults
        .with_task_details(true)
        .with_max_task_details(3)
        .with_queue_details(true)
        .with_max_queue_details(7)
        .with_event_loop_threshold(Duration::from_millis(20))
        .with_worker_threshold(Duration::from_millis(30))
        .with_task_spans(true)
        .with_blocked_thread_check_interval(Some(Duration::from_millis(5)));
    assert!(configured.task_details() && configured.queue_details());
    assert_eq!(configured.max_task_details(), 3);
    assert_eq!(configured.max_queue_details(), 7);
    assert_eq!(configured.event_loop_threshold(), Duration::from_millis(20));
    assert_eq!(configured.worker_threshold(), Duration::from_millis(30));
    assert!(configured.task_spans());
    assert_eq!(
        configured.blocked_thread_check_interval(),
        Some(Duration::from_millis(5))
    );
    assert!(!configured.with_enabled(false).enabled());

    let pipe = PipeOptions::default();
    assert!(pipe.close_on_success() && pipe.close_on_failure());
    assert!(!pipe.with_close_on_success(false).close_on_success());
    assert!(!pipe.with_close_on_failure(false).close_on_failure());
    assert_eq!(
        ShutdownOptions::default()
            .with_task_drain_timeout(Duration::ZERO)
            .task_drain_timeout(),
        Duration::ZERO
    );
}
