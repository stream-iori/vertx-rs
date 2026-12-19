//! Per-poll/drop Dispatch and Span propagation across Contexts and threads.

use super::support::{TraceOutput, local, vertx};
use rstest::rstest;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::Vertx;
use vertx_rs::diagnostics::ExecutionInfo;
use vertx_rs::eventbus::MessageAddress;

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

    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(vertx_rs::diagnostics::DiagnosticsOptions::default().with_task_spans(true))
        .build()
        .unwrap();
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
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn message_callback_and_destructor_keep_the_receiver_dispatch(vertx: Vertx) {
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
            ctx.vertx()
                .event_bus()
                .consumer(&DROP_TRACE)?
                .register(move |_| {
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
    vertx.close().await.unwrap();
    for probe in ["message callback probe", "message destructor probe"] {
        assert!(receiver.text().contains(probe));
        assert!(!sender.text().contains(probe));
    }
}

#[rstest]
#[tokio::test]
async fn default_tasks_keep_the_callers_span_across_poll_and_blocking(vertx: Vertx) {
    use tracing::Instrument;
    use tracing::instrument::WithSubscriber;

    let output = TraceOutput::default();
    let dispatch = output.dispatch();
    let parent = tracing::dispatcher::with_default(&dispatch, || tracing::info_span!("caller"));
    async {
        let task = vertx
            .spawn(async {
                tokio::task::yield_now().await;
                tracing::info!("after yielding");
            })
            .unwrap();
        let job = vertx
            .spawn_blocking(|| tracing::info!("on blocking thread"))
            .unwrap();
        task.await.unwrap();
        job.await.unwrap();
    }
    .instrument(parent)
    .with_subscriber(dispatch)
    .await;
    vertx.close().await.unwrap();
    let text = output.text();
    for event in ["after yielding", "on blocking thread"] {
        assert!(
            text.lines()
                .any(|line| line.contains("caller:") && line.contains(event)),
            "{text}"
        );
    }
}

#[rstest]
#[tokio::test]
async fn default_diagnostics_create_no_task_or_message_spans(vertx: Vertx) {
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;
    use vertx_rs::eventbus::RequestAddress;

    struct SpanProbe(Arc<AtomicUsize>);
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for SpanProbe {
        fn on_new_span(
            &self,
            attrs: &tracing::span::Attributes<'_>,
            _: &tracing::span::Id,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if matches!(
                attrs.metadata().name(),
                "message" | "message_handler" | "context_task" | "blocking_task"
            ) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    const INPUT: MessageAddress<()> = MessageAddress::new("input");
    const CHECK: RequestAddress<(), ()> = RequestAddress::new("check");
    let spans = Arc::new(AtomicUsize::new(0));
    let subscriber = tracing_subscriber::registry().with(SpanProbe(spans.clone()));
    async {
        vertx.spawn_blocking(|| ()).unwrap().await.unwrap();
        let (done, received) = oneshot::channel();
        let deployment = vertx
            .deploy(local(move |ctx| async move {
                let bus = ctx.vertx().event_bus();
                let mut done = Some(done);
                bus.consumer(&INPUT)?.register(move |_| {
                    done.take().unwrap().send(()).unwrap();
                    Ok(())
                })?;
                bus.consumer(&CHECK)?
                    .register(|request| request.reply(()))?;
                Ok(())
            }))
            .await
            .unwrap();
        let bus = vertx.event_bus();
        bus.send(&INPUT, ()).await.unwrap();
        received.await.unwrap();
        bus.request(&CHECK, ()).await.unwrap();
        deployment.stop().await.unwrap();
    }
    .with_subscriber(subscriber)
    .await;
    vertx.close().await.unwrap();
    assert_eq!(spans.load(Ordering::Relaxed), 0);
}

#[rstest]
#[tokio::test]
async fn rollback_discards_an_escaped_inbox_with_a_different_sender_dispatch(vertx: Vertx) {
    use tracing::Instrument;
    use tracing::instrument::WithSubscriber;
    const INPUT: MessageAddress<Arc<()>> = MessageAddress::new("trace.rollback");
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
                    .send(ctx.vertx().event_bus().register_receiver(&INPUT)?)
                    .is_ok()
            );
            let parent =
                tracing::dispatcher::with_default(&sender, || tracing::info_span!("sender_parent"));
            event_bus
                .send(&INPUT, value)
                .instrument(parent)
                .with_subscriber(sender)
                .await?;
            Err(vertx_rs::VertxError::deployment_start_failed("rollback"))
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
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn warn_only_delivery_logs_to_the_receiving_task() {
    use tracing::instrument::WithSubscriber;
    if !super::support::in_test_subprocess(
        "tracing_propagation::warn_only_delivery_logs_to_the_receiving_task",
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
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let sender = TraceOutput::default();
    let receiver = TraceOutput::default();
    let send_dispatch = warn(&sender);
    let (tx, done) = oneshot::channel();
    let (pulled, pull_done) = oneshot::channel();
    vertx
        .deploy(local(move |ctx| async move {
            let mut tx = Some(tx);
            ctx.vertx()
                .event_bus()
                .consumer(&PUSH)?
                .register(move |_| {
                    tracing::warn!("push receiver");
                    tx.take().unwrap().send(()).unwrap();
                    Ok(())
                })?;
            let mut inbox = ctx.vertx().event_bus().register_receiver(&PULL)?;
            ctx.spawn(async move {
                inbox.recv().await.unwrap().unwrap();
                tokio::task::yield_now().await;
                tracing::warn!("pull receiver");
                pulled.send(()).unwrap();
            })?;
            Ok(())
        }))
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
    vertx.close().await.unwrap();
    for message in ["push receiver", "pull receiver"] {
        assert!(receiver.text().contains(message));
        assert!(!sender.text().contains(message));
    }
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

    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(vertx_rs::diagnostics::DiagnosticsOptions::default().with_task_spans(true))
        .build()
        .unwrap();
    let dispatch = tracing_subscriber::registry().with(FailSpan(AtomicUsize::new(0), 1));
    let result = async {
        if on_worker {
            vertx
                .deployment_builder()
                .deploy_many_workers(2, |_| worker(|_| async { Ok(()) }))
                .await
        } else {
            vertx
                .deployment_builder()
                .deploy_many(2, |_| local(|_| async { Ok(()) }))
                .await
        }
    }
    .with_subscriber(dispatch)
    .await;
    assert!(
        matches!(&result, Err(VertxError::BatchDeploymentFailed { cause, rollback })
            if matches!(cause.as_ref(), VertxError::Panic(failure) if failure.message == "deployment span failed")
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
            if matches!(cause.as_ref(), VertxError::Panic(failure) if failure.message == "deployment span failed")
            && matches!(&cleanup[..], [VertxError::Panic(failure)] if failure.message == "unstarted cleanup failed"))
    );
    assert_eq!(vertx.diagnostics_snapshot().active_deployments, 0);
    vertx.deploy(local(|_| async { Ok(()) })).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), vertx.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(vertx.diagnostics_snapshot().active_tasks, 0);
}
