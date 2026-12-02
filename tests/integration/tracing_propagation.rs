//! Per-poll/drop Dispatch and Span propagation across Contexts and threads.

use super::support::{TraceOutput, local, vx};
use rstest::rstest;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{ExecutionInfo, MessageAddress, Vertx};

#[tokio::test]
async fn span_creation_can_reenter_deployment_admission() {
    use tracing_subscriber::prelude::*;

    if !super::support::in_test_subprocess(
        "tracing_propagation::span_creation_can_reenter_deployment_admission",
    ) {
        return;
    }

    struct Probe {
        reentries: Arc<AtomicUsize>,
        vertx: Vertx,
    }
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Probe {
        fn on_new_span(
            &self,
            attributes: &tracing::span::Attributes<'_>,
            _: &tracing::span::Id,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if attributes.metadata().name() == "context_task" && ExecutionInfo::current().is_some()
            {
                self.vertx.timer(Duration::ZERO).unwrap();
                self.reentries.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let reentries = Arc::new(AtomicUsize::new(0));
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(Probe {
        reentries: reentries.clone(),
        vertx: vx.clone(),
    }))
    .unwrap();
    vx.deploy(|| local(|vertx| async move { vertx.spawn_local(async { Ok(()) })?.await }))
        .await
        .unwrap();
    assert_eq!(reentries.load(Ordering::Relaxed), 1);
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn message_future_destructor_uses_sender_dispatch_even_with_a_different_receiver_dispatch(
    vx: Vertx,
) {
    use tracing::instrument::WithSubscriber;
    const DROP_TRACE: MessageAddress<()> = MessageAddress::new("drop-trace");
    struct DropProbe(vertx_rs::ContextId);
    impl Drop for DropProbe {
        fn drop(&mut self) {
            assert_eq!(ExecutionInfo::current().unwrap().context_id, self.0);
            tracing::info!("message destructor probe");
        }
    }
    let receiver = TraceOutput::default();
    let sender = TraceOutput::default();
    let (send, ready) = oneshot::channel();
    vx.deploy(move || {
        local(move |vertx| async move {
            let id = ExecutionInfo::current().unwrap().context_id;
            let mut send = Some(send);
            vertx
                .event_bus()
                .consumer(&DROP_TRACE)?
                .processor(move |_| {
                    assert_eq!(ExecutionInfo::current().unwrap().context_id, id);
                    tracing::info!("message callback probe");
                    let send = send.take().unwrap();
                    async move {
                        let _probe = DropProbe(id);
                        send.send(()).ok();
                        futures::future::pending::<()>().await;
                        Ok(())
                    }
                })?;
            Ok(())
        })
    })
    .with_subscriber(receiver.dispatch())
    .await
    .unwrap();
    vx.event_bus()
        .send(&DROP_TRACE, ())
        .with_subscriber(sender.dispatch())
        .await
        .unwrap();
    ready.await.unwrap();
    vx.close().await.unwrap();
    for probe in ["message callback probe", "message destructor probe"] {
        assert!(sender.text().contains(probe));
        assert!(!receiver.text().contains(probe));
    }
}
