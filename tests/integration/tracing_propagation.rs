//! Per-poll/drop Dispatch and Span propagation across Contexts and threads.

use super::support::{TraceOutput, local, runtime};
use rstest::rstest;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{ExecutionInfo, MessageAddress, Vertx, VertxRuntime};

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

    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vx = runtime.vertx();
    let reentries = Arc::new(AtomicUsize::new(0));
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(Probe {
        reentries: reentries.clone(),
        vertx: vx.clone(),
    }))
    .unwrap();
    vx.deploy(local(|vertx| async move {
        vertx.spawn_local(async { Ok(()) })?.await
    }))
    .await
    .unwrap();
    assert_eq!(reentries.load(Ordering::Relaxed), 1);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn message_future_destructor_uses_sender_dispatch_even_with_a_different_receiver_dispatch(
    runtime: VertxRuntime,
) {
    let vx = runtime.vertx();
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
    vx.deploy(local(move |vertx| async move {
        let id = ExecutionInfo::current().unwrap().context_id;
        let mut send = Some(send);
        vertx.event_bus().consumer(&DROP_TRACE)?.handler(move |_| {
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
    }))
    .with_subscriber(receiver.dispatch())
    .await
    .unwrap();
    vx.event_bus()
        .send(&DROP_TRACE, ())
        .with_subscriber(sender.dispatch())
        .await
        .unwrap();
    ready.await.unwrap();
    runtime.close().await.unwrap();
    for probe in ["message callback probe", "message destructor probe"] {
        assert!(sender.text().contains(probe));
        assert!(!receiver.text().contains(probe));
    }
}

#[tokio::test]
async fn handler_trace_stays_open_until_the_future_finishes() {
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;

    if !super::support::in_test_subprocess(
        "tracing_propagation::handler_trace_stays_open_until_the_future_finishes",
    ) {
        return;
    }

    #[derive(Debug, PartialEq, Eq)]
    enum SpanEvent {
        Created,
        Closed,
    }

    struct SpanProbe(tokio::sync::mpsc::UnboundedSender<SpanEvent>);
    impl<S> tracing_subscriber::Layer<S> for SpanProbe
    where
        S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
    {
        fn on_new_span(
            &self,
            attributes: &tracing::span::Attributes<'_>,
            _: &tracing::span::Id,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if attributes.metadata().name() == "message_handler" {
                self.0.send(SpanEvent::Created).ok();
            }
        }

        fn on_close(&self, id: tracing::span::Id, ctx: tracing_subscriber::layer::Context<'_, S>) {
            if ctx
                .span(&id)
                .is_some_and(|span| span.name() == "message_handler")
            {
                self.0.send(SpanEvent::Closed).ok();
            }
        }
    }

    const ADDRESS: MessageAddress<()> = MessageAddress::new("handler-trace");
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vx = runtime.vertx();
    let (entered, started) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    vx.deploy(local(move |vertx| async move {
        let mut signals = Some((entered, gate));
        vertx.event_bus().consumer(&ADDRESS)?.handler(move |_| {
            let (entered, gate) = signals.take().unwrap();
            async move {
                entered.send(()).unwrap();
                gate.await.unwrap();
                Ok(())
            }
        })?;
        Ok(())
    }))
    .await
    .unwrap();

    let (report, mut events) = tokio::sync::mpsc::unbounded_channel();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(SpanProbe(report)));
    vx.event_bus()
        .send(&ADDRESS, ())
        .with_subscriber(dispatch.clone())
        .await
        .unwrap();
    let timeout = Duration::from_secs(2);
    tokio::time::timeout(timeout, started)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(events.try_recv(), Ok(SpanEvent::Created));
    assert_eq!(
        events.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    );
    release.send(()).unwrap();
    assert_eq!(
        tokio::time::timeout(timeout, events.recv()).await.unwrap(),
        Some(SpanEvent::Closed)
    );
    runtime.close().await.unwrap();
}
