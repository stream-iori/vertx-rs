//! Per-poll/drop Dispatch and Span propagation across Contexts and threads.

use super::support::{TraceOutput, local, runtime};
use rstest::rstest;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{VertxRuntime, diagnostics::ExecutionInfo, eventbus::MessageAddress};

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
                let _builder = vertx_rs::EventLoopContext::try_current()
                    .unwrap()
                    .vertx()
                    .event_bus()
                    .consumer(&MessageAddress::<()>::new("probe"))
                    .unwrap();
                self.reentries.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let reentries = Arc::new(AtomicUsize::new(0));
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(Probe {
        reentries: reentries.clone(),
    }))
    .unwrap();
    vertx
        .deploy(local(|ctx| async move {
            ctx.spawn(async {})?.await?;
            Ok(())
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
    let vertx = runtime.vertx();
    use tracing::instrument::WithSubscriber;
    const DROP_TRACE: MessageAddress<()> = MessageAddress::new("drop-trace");
    struct DropProbe(vertx_rs::diagnostics::ContextId);
    impl Drop for DropProbe {
        fn drop(&mut self) {
            assert_eq!(ExecutionInfo::current().unwrap().context_id, self.0);
            tracing::info!("message destructor probe");
        }
    }
    let receiver = TraceOutput::default();
    let sender = TraceOutput::default();
    let (send, ready) = oneshot::channel();
    vertx
        .deploy(local(move |ctx| async move {
            let id = ExecutionInfo::current().unwrap().context_id;
            let mut send = Some(send);
            ctx.vertx().event_bus().on_message(&DROP_TRACE, move |_| {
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
    vertx
        .event_bus()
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
    let vertx = runtime.vertx();
    let (entered, started) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    vertx
        .deploy(local(move |ctx| async move {
            let mut signals = Some((entered, gate));
            ctx.vertx().event_bus().on_message(&ADDRESS, move |_| {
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
    vertx
        .event_bus()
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

#[rstest]
#[tokio::test]
async fn pull_receiver_can_instrument_poll_and_drop_without_leaking_the_dispatch(
    runtime: VertxRuntime,
) {
    use tracing::instrument::WithSubscriber;
    const INPUT: MessageAddress<()> = MessageAddress::new("trace.pull");
    let vertx = runtime.vertx();
    let receiver = TraceOutput::default();
    let sender = TraceOutput::default();
    let (finish, done) = oneshot::channel();
    vertx
        .deploy(local(move |ctx| async move {
            let mut inbox = ctx.vertx().event_bus().subscribe(&INPUT)?;
            ctx.spawn(async move {
                let (_, trace) = inbox.recv_traced().await?.unwrap();
                let mut work = Box::pin(trace.instrument(async {
                    let _guard = std::mem::DropGuard::new((), |()| tracing::info!("pull drop"));
                    tracing::info!("pull poll");
                    std::future::pending::<()>().await;
                }));
                assert!(futures::poll!(&mut work).is_pending());
                drop(work);
                tracing::info!("outside pull");
                finish.send(()).unwrap();
                Ok::<_, vertx_rs::VertxError>(())
            })?;
            Ok(())
        }))
        .with_subscriber(receiver.dispatch())
        .await
        .unwrap();
    vertx
        .event_bus()
        .send(&INPUT, ())
        .with_subscriber(sender.dispatch())
        .await
        .unwrap();
    done.await.unwrap();
    runtime.close().await.unwrap();
    for probe in ["pull poll", "pull drop"] {
        assert!(sender.text().contains(probe));
        assert!(!receiver.text().contains(probe));
    }
    assert!(receiver.text().contains("outside pull"));
    assert!(!sender.text().contains("outside pull"));
}

#[rstest]
#[tokio::test]
async fn rollback_discards_an_escaped_inbox_under_the_original_sender_dispatch(
    runtime: VertxRuntime,
) {
    use tracing::{Instrument, instrument::WithSubscriber};
    const INPUT: MessageAddress<Arc<()>> = MessageAddress::new("trace.rollback");
    let vertx = runtime.vertx();
    let sender = TraceOutput::default().dispatch();
    let receiver = TraceOutput::default().dispatch();
    let (escape, retained) = oneshot::channel();
    let item = Arc::new(());
    let value = item.clone();
    let result = vertx
        .deploy(local(move |ctx| async move {
            let event_bus = ctx.vertx().event_bus();
            assert!(
                escape
                    .send(ctx.vertx().event_bus().subscribe(&INPUT)?)
                    .is_ok()
            );
            let parent =
                tracing::dispatcher::with_default(&sender, || tracing::info_span!("sender_parent"));
            event_bus
                .send(&INPUT, value)
                .instrument(parent)
                .with_subscriber(sender)
                .await?;
            Err(vertx_rs::VertxError::DeploymentStartFailed(
                "rollback".into(),
            ))
        }))
        .with_subscriber(receiver)
        .await;
    assert!(matches!(
        result,
        Err(vertx_rs::VertxError::DeploymentStartFailed(_))
    ));
    assert_eq!(Arc::strong_count(&item), 1);
    assert_eq!(vertx.diagnostics_snapshot().active_consumers, 0);
    drop(retained.await.unwrap());
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn warn_only_delivery_keeps_the_sender_dispatch_without_debug_spans() {
    use tracing::instrument::WithSubscriber;
    if !super::support::in_test_subprocess(
        "tracing_propagation::warn_only_delivery_keeps_the_sender_dispatch_without_debug_spans",
    ) {
        return;
    }
    fn warn(output: &TraceOutput) -> tracing::Dispatch {
        tracing::Dispatch::new(
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::WARN)
                .with_writer(output.clone())
                .finish(),
        )
    }
    const PUSH: MessageAddress<()> = MessageAddress::new("warn.push");
    const PULL: MessageAddress<()> = MessageAddress::new("warn.pull");
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let sender = TraceOutput::default();
    let receiver = TraceOutput::default();
    let send_dispatch = warn(&sender);
    let (tx, done) = oneshot::channel();
    let (pulled, pull_done) = oneshot::channel();
    vertx
        .deployer()
        .start(async move |ctx| {
            let mut tx = Some(tx);
            ctx.vertx().event_bus().on_message(&PUSH, move |_| {
                tracing::warn!("push sender");
                tx.take().unwrap().send(()).unwrap();
                Ok(())
            })?;
            let mut inbox = ctx.vertx().event_bus().subscribe(&PULL)?;
            ctx.spawn(async move {
                let (_, trace) = inbox.recv_traced().await.unwrap().unwrap();
                trace
                    .instrument(async {
                        tokio::task::yield_now().await;
                        tracing::warn!("pull sender");
                    })
                    .await;
                tracing::warn!("pull restored");
                pulled.send(()).unwrap();
            })?;
            Ok(())
        })
        .with_subscriber(warn(&receiver))
        .await
        .unwrap();
    assert!(tracing::level_filters::LevelFilter::current() < tracing::Level::DEBUG);
    let event_bus = vertx.event_bus();
    async {
        event_bus.try_send(&PUSH, ()).unwrap();
        event_bus.send(&PULL, ()).await.unwrap();
    }
    .with_subscriber(send_dispatch)
    .await;
    done.await.unwrap();
    pull_done.await.unwrap();
    runtime.close().await.unwrap();
    for message in ["push sender", "pull sender"] {
        assert!(sender.text().contains(message));
        assert!(!receiver.text().contains(message));
    }
    assert!(receiver.text().contains("pull restored"));
    assert!(!sender.text().contains("pull restored"));
}

#[tokio::test]
async fn task_span_panic_rolls_back_direct_and_deferred_deployments() {
    // Isolate tracing callsite registration from other tests installing dispatchers.
    if !super::support::in_test_subprocess(
        "tracing_propagation::task_span_panic_rolls_back_direct_and_deferred_deployments",
    ) {
        return;
    }
    check_span_rollback(false).await;
    check_span_rollback(true).await;
}

async fn check_span_rollback(on_worker: bool) {
    use super::support::worker;
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;
    use vertx_rs::VertxError;

    struct FailSpan(AtomicUsize, usize);
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for FailSpan {
        fn on_new_span(
            &self,
            attributes: &tracing::span::Attributes<'_>,
            _: &tracing::span::Id,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if attributes.metadata().name() == "context_task"
                && self.0.fetch_add(1, Ordering::Relaxed) == self.1
            {
                panic!("deployment span failed");
            }
        }
    }

    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let dispatch = tracing_subscriber::registry().with(FailSpan(AtomicUsize::new(0), 1));
    let result = async {
        if on_worker {
            vertx
                .deployer()
                .deploy_workers(2, |_| worker(|_| async { Ok(()) }))
                .await
        } else {
            vertx
                .deployer()
                .deploy_many(2, |_| local(|_| async { Ok(()) }))
                .await
        }
    }
    .with_subscriber(dispatch)
    .await;
    assert!(
        matches!(&result, Err(VertxError::BatchDeploymentFailed { cause, rollback })
            if matches!(cause.as_ref(), VertxError::Panic(message) if message == "deployment span failed")
            && rollback.is_empty()),
        "{result:?}"
    );
    assert_eq!(vertx.diagnostics_snapshot().active_deployments, 0);
    // The driver owns an unstarted Verticle. Its destructor may fail too.
    let cleanup = std::mem::DropGuard::new((), |_| panic!("unstarted cleanup failed"));
    let dispatch = tracing_subscriber::registry().with(FailSpan(AtomicUsize::new(0), 0));
    let cleanup = async move {
        drop(cleanup);
        Ok(())
    };
    let failure = async {
        if on_worker {
            vertx.deploy_worker(worker(move |_| cleanup)).await
        } else {
            vertx.deploy(local(move |_| cleanup)).await
        }
    }
    .with_subscriber(dispatch)
    .await
    .unwrap_err();
    assert!(
        matches!(failure, VertxError::LifecycleFailed { cause, cleanup }
            if matches!(cause.as_ref(), VertxError::Panic(message) if message == "deployment span failed")
            && matches!(&cleanup[..], [VertxError::Panic(message)] if message == "unstarted cleanup failed"))
    );
    assert_eq!(vertx.diagnostics_snapshot().active_deployments, 0);
    vertx.deploy(local(|_| async { Ok(()) })).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), runtime.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(vertx.diagnostics_snapshot().active_tasks, 0);
}
