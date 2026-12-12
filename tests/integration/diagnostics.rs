//! Read-only snapshots, bounded details and lifecycle accounting.

use super::support::{call_on_context, runtime};
use rstest::rstest;
use tokio::sync::oneshot;
use vertx_rs::{
    Result, Verticle, VertxError, VertxRuntime, diagnostics::CloseStage,
    diagnostics::DeploymentStage, eventbus::MessageAddress,
};

#[rstest]
#[tokio::test]
async fn diagnostics_show_cleanup_stage_while_stop_is_pending(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    struct StopGate {
        entered: Option<oneshot::Sender<()>>,
        release: Option<oneshot::Receiver<()>>,
    }
    impl Verticle for StopGate {
        async fn start(&mut self, _vertx: &vertx_rs::LocalContext) -> Result<()> {
            Ok(())
        }
        async fn stop(&mut self, _vertx: &vertx_rs::StopContext) -> Result<()> {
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
    let id = vx
        .deploy(StopGate {
            entered: Some(entered),
            release: Some(wait),
        })
        .await
        .unwrap();
    let close = tokio::spawn(runtime.close());
    ready.await.unwrap();
    let snapshot = vx.diagnostics();
    release.send(()).unwrap();
    close.await.unwrap().unwrap();
    assert_eq!(snapshot.close_stage, CloseStage::Deployments);
    assert!(
        snapshot
            .deployments
            .iter()
            .any(|d| d.deployment_id == id.id() && d.stage == DeploymentStage::Stopping)
    );
    assert!(vx.diagnostics().deployments.is_empty());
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
        .diagnostics(vertx_rs::diagnostics::DiagnosticsOptions {
            enabled,
            queue_details: true,
            max_queue_details: 1,
            ..Default::default()
        })
        .build()
        .unwrap();
    let vx = runtime.vertx();
    let snapshot = call_on_context(vx, |vertx| {
        let bus = vertx.event_bus();
        vertx.consumer(&A)?.handler(|_| Ok(()))?;
        vertx.consumer(&B)?.handler(|_| Ok(()))?;
        bus.publish(&A, ())?;
        Ok(vertx.vertx().diagnostics())
    })
    .await
    .unwrap();
    assert_eq!(snapshot.enabled, enabled);
    assert_eq!(snapshot.active_consumers, 2 * usize::from(enabled));
    assert_eq!(snapshot.queues.len(), usize::from(enabled));
    assert_eq!(snapshot.queue_details_truncated, enabled);
    assert_eq!(snapshot.queued_messages, usize::from(enabled));
    runtime.close().await.unwrap();
    let snapshot = vx.diagnostics();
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
