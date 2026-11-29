//! Builder defaults and explicit overrides.

use super::support::{local, vx, worker};
use rstest::rstest;
use std::time::Duration;
use vertx_rs::{CloseStage, DeploymentOptions, ShutdownOptions, Vertx, VertxError};

#[rstest]
#[case::default(Vertx::builder(), std::thread::available_parallelism().map_or(2, |n| n.get().saturating_mul(2)))]
#[case::explicit(Vertx::builder().event_loop_threads(1).worker_threads(2), 1)]
#[tokio::test]
async fn fallible_builder_creates_a_closable_instance(
    #[case] builder: vertx_rs::VertxBuilder,
    #[case] event_loops: usize,
) {
    let vx = builder.build().unwrap();
    assert_eq!(vx.event_loop_count(), event_loops);
    assert!(vx.worker_thread_count() > 0);
    vx.close().await.unwrap();
    assert_eq!(vx.diagnostics().close_stage, CloseStage::Closed);
}

#[rstest]
#[case::event_loop(0, 1, Duration::from_secs(1))]
#[case::worker(1, 0, Duration::from_secs(1))]
#[case::shutdown_wait_timeout(1, 1, Duration::ZERO)]
#[test]
fn builder_rejects_invalid_options(
    #[case] event_loops: usize,
    #[case] workers: usize,
    #[case] wait_timeout: Duration,
) {
    let result = Vertx::builder()
        .event_loop_threads(event_loops)
        .worker_threads(workers)
        .shutdown_options(ShutdownOptions {
            wait_timeout,
            ..ShutdownOptions::default()
        })
        .build();
    assert!(matches!(result, Err(VertxError::InvalidOptions(_))));
}

#[rstest]
#[tokio::test]
async fn each_deploy_entry_defaults_to_one_member(vx: Vertx) {
    let local_factory = || local(|_| async { Ok(()) });
    let worker_factory = || worker(|_| async { Ok(()) });
    let groups = [
        vx.deploy(local_factory).await,
        vx.deploy_worker(worker_factory).await,
        vx.deploy_with(move |_| local_factory(), DeploymentOptions::default())
            .await,
        vx.deploy_worker_with(move |_| worker_factory(), DeploymentOptions::default())
            .await,
    ];
    for group in groups {
        let group = group.unwrap();
        assert_eq!(group.members().len(), 1);
        assert_eq!(group.single_member().unwrap().id(), group.members()[0].id());
        group.stop().await.unwrap();
    }
    vx.close().await.unwrap();
}

#[tokio::test]
async fn shutdown_defaults_allow_zero_task_drain_grace() {
    let options = ShutdownOptions::default();
    assert_eq!(options.wait_timeout, Duration::from_secs(1));
    assert_eq!(options.task_drain_grace, Duration::from_millis(500));
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .shutdown_options(ShutdownOptions {
            task_drain_grace: Duration::ZERO,
            ..options
        })
        .build()
        .unwrap();
    vx.close().await.unwrap();
}

#[tokio::test]
async fn default_worker_pool_size_is_20() {
    let vx = Vertx::builder().event_loop_threads(1).build().unwrap();
    assert_eq!(vx.worker_thread_count(), 20);
    vx.close().await.unwrap();
}

#[tokio::test]
async fn builder_overrides() {
    let vx = Vertx::builder()
        .event_loop_threads(3)
        .worker_threads(4)
        .build()
        .unwrap();
    assert_eq!(vx.event_loop_count(), 3);
    assert_eq!(vx.worker_thread_count(), 4);
    vx.close().await.unwrap();
}
