//! Read-only snapshots, bounded details and lifecycle accounting.

use super::support::{call_on_context, vx};
use rstest::rstest;
use tokio::sync::oneshot;
use vertx_rs::{CloseStage, DeploymentStage, MessageAddress, Result, Verticle, Vertx, VertxError};

#[rstest]
#[tokio::test]
async fn diagnostics_show_cleanup_stage_while_stop_is_pending(vx: Vertx) {
    struct StopGate {
        entered: Option<oneshot::Sender<()>>,
        release: Option<oneshot::Receiver<()>>,
    }
    impl Verticle for StopGate {
        async fn start(&mut self, _vertx: &Vertx) -> Result<()> {
            Ok(())
        }
        async fn stop(&mut self, _vertx: &Vertx) -> Result<()> {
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
        .deploy(|| StopGate {
            entered: Some(entered),
            release: Some(wait),
        })
        .await
        .unwrap();
    let owner = vx.clone();
    let close = tokio::spawn(async move { owner.close().await });
    ready.await.unwrap();
    let snapshot = vx.diagnostics();
    release.send(()).unwrap();
    close.await.unwrap().unwrap();
    assert_eq!(snapshot.close_stage, CloseStage::Deployments);
    assert!(
        snapshot.deployments.iter().any(
            |d| d.deployment_id == id.members()[0].id() && d.stage == DeploymentStage::Stopping
        )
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
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(vertx_rs::DiagnosticsOptions {
            enabled,
            queue_details: true,
            max_queue_details: 1,
            ..Default::default()
        })
        .build()
        .unwrap();
    let snapshot = call_on_context(&vx, |vertx| {
        let bus = vertx.event_bus();
        bus.consumer(&A)?.handler(|_| Ok(()))?;
        bus.consumer(&B)?.handler(|_| Ok(()))?;
        bus.try_send(&A, ())?;
        Ok(vertx.diagnostics())
    })
    .await
    .unwrap();
    assert_eq!(snapshot.enabled, enabled);
    assert_eq!(snapshot.active_consumers, 2 * usize::from(enabled));
    assert_eq!(snapshot.queues.len(), usize::from(enabled));
    assert_eq!(snapshot.queue_details_truncated, enabled);
    assert_eq!(snapshot.queued_messages, usize::from(enabled));
    vx.close().await.unwrap();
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
