//! Read-only snapshots, bounded details and lifecycle accounting.

use super::support::{call_on_context, runtime};
use rstest::rstest;
use std::sync::Arc;
use tokio::sync::oneshot;
use vertx_rs::{
    Result, Verticle, VertxError, VertxRuntime,
    diagnostics::{AffinityStatus, CloseStage, DeploymentStage, DiagnosticsOptions, ExecutionInfo},
    eventbus::MessageAddress,
    runtime::CpuAffinity,
};

#[rstest]
#[case::auto(CpuAffinity::Auto)]
#[case::disabled(CpuAffinity::Disabled)]
#[tokio::test]
async fn event_loop_placement_matches_managed_tasks_and_survives_close(
    #[case] policy: CpuAffinity,
) {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(2)
        .event_loop_cpu_affinity(policy)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let records = vertx.diagnostics_snapshot().event_loop_affinities;
    assert_eq!(records.len(), 2);
    assert_ne!(records[0].thread_id, records[1].thread_id);
    for record in records.iter() {
        let location = vertx
            .spawn(async {
                let info = ExecutionInfo::current().unwrap();
                (info.event_loop_id.unwrap(), std::thread::current().id())
            })
            .unwrap()
            .await
            .unwrap();
        assert_eq!(location, (record.event_loop_id, record.thread_id));
        match policy {
            CpuAffinity::Disabled => assert_eq!(record.status, AffinityStatus::Disabled),
            CpuAffinity::Auto if cfg!(target_os = "linux") => {
                assert!(matches!(
                    record.status,
                    AffinityStatus::Bound | AffinityStatus::Fallback
                ));
            }
            CpuAffinity::Auto => assert_eq!(record.status, AffinityStatus::Unsupported),
        }
        if record.status == AffinityStatus::Bound {
            assert!(record.bound_cpu.is_some());
            assert_eq!(record.requested_cpu, record.bound_cpu);
        } else {
            assert_eq!(record.bound_cpu, None);
        }
    }
    runtime.close().await.unwrap();
    assert!(Arc::ptr_eq(
        &records,
        &vertx.diagnostics_snapshot().event_loop_affinities
    ));
}

#[rstest]
#[tokio::test]
async fn diagnostics_show_cleanup_stage_while_stop_is_pending(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    struct StopGate {
        entered: Option<oneshot::Sender<()>>,
        release: Option<oneshot::Receiver<()>>,
    }
    impl Verticle for StopGate {
        async fn start(&mut self, _ctx: &vertx_rs::EventLoopContext) -> Result<()> {
            Ok(())
        }
        async fn stop(&mut self, _ctx: &vertx_rs::StopContext) -> Result<()> {
            self.entered.take().unwrap().send(()).ok();
            self.release
                .take()
                .unwrap()
                .await
                .map_err(|_| VertxError::ReplyClosed)
        }
    }
    let (entered, ready) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let id = vertx
        .deploy(StopGate {
            entered: Some(entered),
            release: Some(wait),
        })
        .await
        .unwrap();
    let close = tokio::spawn(runtime.close());
    ready.await.unwrap();
    let snapshot = vertx.diagnostics_snapshot();
    release.send(()).unwrap();
    close.await.unwrap().unwrap();
    assert_eq!(snapshot.close_stage, CloseStage::Deployments);
    assert!(
        snapshot
            .deployments
            .iter()
            .any(|d| d.deployment_id == id.id() && d.stage == DeploymentStage::Stopping)
    );
    assert!(vertx.diagnostics_snapshot().deployments.is_empty());
}

#[rstest]
#[case::enabled(true)]
#[case::disabled(false)]
#[tokio::test]
async fn queue_diagnostics_are_bounded_and_clear_after_close(#[case] enabled: bool) {
    const A: MessageAddress<()> = MessageAddress::new("a");
    const B: MessageAddress<()> = MessageAddress::new("b");
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(
            DiagnosticsOptions::default()
                .with_enabled(enabled)
                .with_queue_details(true)
                .with_max_queue_details(1),
        )
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let snapshot = call_on_context(vertx, |ctx| {
        let event_bus = ctx.vertx().event_bus();
        ctx.vertx().event_bus().on_message(&A, |_| Ok(()))?;
        ctx.vertx().event_bus().on_message(&B, |_| Ok(()))?;
        event_bus.publish(&A, ())?;
        Ok(ctx.vertx().diagnostics_snapshot())
    })
    .await
    .unwrap();
    assert_eq!(snapshot.enabled, enabled);
    assert_eq!(snapshot.event_loop_affinities.len(), usize::from(enabled));
    assert_eq!(snapshot.active_consumers, 2 * usize::from(enabled));
    assert_eq!(snapshot.queues.len(), usize::from(enabled));
    assert_eq!(snapshot.queue_details_truncated, enabled);
    assert_eq!(snapshot.queued_messages, usize::from(enabled));
    runtime.close().await.unwrap();
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!(snapshot.active_consumers, 0);
    assert_eq!(
        (
            snapshot.queued_messages,
            snapshot.reserved_slots,
            snapshot.waiting_senders
        ),
        (0, 0, 0)
    );
    assert!(snapshot.queues.is_empty());
}
