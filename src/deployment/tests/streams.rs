//! Backpressure cancellation, context isolation and pipe ending policies.

use super::support::{PipeProbe, ProbeSink, TraceOutput, capture, observe_on_instance, runtime};
use rstest::rstest;
use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{Semaphore, oneshot};
use vertx_rs::{
    VertxError, VertxRuntime, diagnostics::ExecutionInfo, eventbus::ConsumerOptions,
    eventbus::MessageAddress,
};

#[tokio::test]
async fn pipe_local_futures_keep_context_and_spans_across_interleaved_awaits() {
    use futures::{SinkExt, StreamExt};
    use tracing::Instrument;
    use tracing::instrument::WithSubscriber;
    let output = TraceOutput::default();
    let dispatch = output.dispatch();
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let a = capture(vertx).with_subscriber(dispatch.clone()).await;
    let b = capture(vertx).with_subscriber(dispatch.clone()).await;
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let mut tasks = Vec::new();
    for (ctx, execution) in [a, b] {
        let id = execution.context_id;
        let span = tracing::dispatcher::with_default(
            &dispatch,
            || tracing::info_span!("local_pipe", owner = %id),
        );
        let gate = barrier.clone();
        tasks.push(
            async {
                ctx.context().unwrap().spawn(async move {
                    let child = {
                        let thread = std::thread::current().id();
                        let local = Rc::new(Cell::new(0));
                        let source_state = local.clone();
                        let source = futures::stream::iter([1u32, 2]).then(move |value| {
                            let (gate, state) = (gate.clone(), source_state.clone());
                            async move {
                                gate.wait().await;
                                assert_eq!(ExecutionInfo::current().unwrap().context_id, id);
                                assert_eq!(std::thread::current().id(), thread);
                                state.set(state.get() + 1);
                                tracing::info!(probe_context = %id, "local pipe probe");
                                Ok(value)
                            }
                        });
                        let probe = Arc::new(PipeProbe::default());
                        probe.ready.store(true, Ordering::SeqCst);
                        let sink_state = local.clone();
                        let sink = ProbeSink::new(probe.clone()).with(move |value| {
                            let state = sink_state.clone();
                            async move {
                                assert_eq!(ExecutionInfo::current().unwrap().context_id, id);
                                state.set(state.get() + 1);
                                Ok(value)
                            }
                        });
                        crate::EventLoopContext::try_current()?.spawn(async move {
                            vertx_rs::stream::pipe_to(source, sink).await?;
                            assert_eq!(local.get(), 4);
                            assert_eq!(*probe.values.lock().unwrap(), vec![1, 2]);
                            Ok(())
                        })?
                    };
                    child.await?
                })
            }
            .instrument(span)
            .with_subscriber(dispatch.clone())
            .await
            .unwrap(),
        );
    }
    for task in tasks {
        task.await.unwrap();
    }
    runtime.close().await.unwrap();
    let text = output.text();
    let lines: Vec<_> = text
        .lines()
        .filter(|line| line.contains("local pipe probe"))
        .collect();
    assert_eq!(lines.len(), 4, "{text}");
    for line in lines {
        let id = line.split("probe_context=").nth(1).unwrap();
        assert!(line.contains(&format!("context_id={id}")), "{line}");
    }
}

#[rstest]
#[tokio::test]
async fn send_abort_and_timeout_release_waiters_and_drop_on_context(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const BLOCKED_SEND: MessageAddress<u32> = MessageAddress::new("blocked-send");
    struct DropContext {
        expected: vertx_rs::diagnostics::ContextId,
        dropped: Arc<AtomicUsize>,
    }
    impl Drop for DropContext {
        fn drop(&mut self) {
            assert_eq!(ExecutionInfo::current().unwrap().context_id, self.expected);
            self.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }
    let (ctx, execution) = capture(vertx).await;
    let event_bus = vertx.event_bus();
    let gate = Arc::new(Semaphore::new(0));
    let (_handler, mut observed) = observe_on_instance(
        vertx,
        &BLOCKED_SEND,
        ConsumerOptions::new()
            .with_queue_capacity(1)
            .with_max_concurrency(1),
        Some(gate.clone()),
    )
    .await;
    event_bus.send(&BLOCKED_SEND, 0).await.unwrap();
    assert_eq!(observed.recv().await.unwrap().into_body(), 0);
    event_bus.send(&BLOCKED_SEND, 1).await.unwrap();
    let (notify_waiting, waiting) = oneshot::channel();
    let dropped = Arc::new(AtomicUsize::new(0));
    let probe = DropContext {
        expected: execution.context_id,
        dropped: dropped.clone(),
    };
    let sender_bus = event_bus.clone();
    let task = ctx
        .context()
        .unwrap()
        .spawn(async move {
            let _drop_context = probe;
            let mut sending = std::pin::pin!(sender_bus.send(&BLOCKED_SEND, 2));
            assert!(futures::poll!(sending.as_mut()).is_pending());
            notify_waiting.send(()).unwrap();
            sending.await
        })
        .unwrap();
    waiting.await.unwrap();
    assert_eq!(vertx.diagnostics_snapshot().waiting_senders, 1);
    task.abort();
    assert!(matches!(task.await, Err(VertxError::TaskCancelled)));
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    assert_eq!(vertx.diagnostics_snapshot().waiting_senders, 0);
    tokio::time::pause();
    {
        let mut sending = std::pin::pin!(tokio::time::timeout(
            Duration::from_millis(5),
            event_bus.send(&BLOCKED_SEND, 3),
        ));
        assert!(futures::poll!(sending.as_mut()).is_pending());
        assert_eq!(vertx.diagnostics_snapshot().waiting_senders, 1);
        assert!(sending.await.is_err());
    }
    tokio::time::resume();
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!((snapshot.waiting_senders, snapshot.reserved_slots), (0, 0));
    gate.add_permits(1);
    assert_eq!(observed.recv().await.unwrap().into_body(), 1);
    assert_eq!(vertx.diagnostics_snapshot().queued_messages, 0);
    gate.add_permits(1);
    runtime.close().await.unwrap();
}

#[rstest]
#[case::own_scope_cancelled(true)]
#[case::foreign_source_failed(false)]
#[tokio::test]
async fn pipe_distinguishes_own_shutdown_from_foreign_source_failure(#[case] same_scope: bool) {
    let (runtime, mut events) = super::support::reporting_runtime();
    let vertx = runtime.vertx();
    let (owner, _) = capture(vertx).await;
    let source = if same_scope {
        owner.clone()
    } else {
        capture(vertx).await.0
    };
    let stopping = source
        .context()
        .unwrap()
        .scope()
        .cancel
        .clone()
        .cancelled_owned();

    let source_id = source.id();
    let stream = futures::stream::once(async move {
        stopping.await;
        Err(VertxError::DeploymentUnavailable(source_id))
    });
    let probe = Arc::new(PipeProbe::default());
    probe.ready.store(true, Ordering::SeqCst);

    let before = vertx.diagnostics_snapshot();
    let sink = ProbeSink::new(probe.clone());
    let task = owner
        .context()
        .unwrap()
        .spawn(async move {
            vertx_rs::stream::pipe_to(stream, sink)
                .await
                .map_err(Into::into)
        })
        .unwrap();
    owner
        .context()
        .unwrap()
        .spawn(async { Ok(()) })
        .unwrap()
        .await
        .unwrap();
    source.stop().await.unwrap();
    assert!(matches!(task.await, Err(VertxError::DeploymentUnavailable(id)) if id == source.id()));
    assert_eq!(
        usize::from(events.try_recv().is_ok()),
        usize::from(!same_scope)
    );
    assert!(events.try_recv().is_err());
    assert_eq!(*probe.calls.lock().unwrap(), vec!["close"]);
    let after = vertx.diagnostics_snapshot();
    assert_eq!(
        after.failed_tasks - before.failed_tasks,
        u64::from(!same_scope)
    );
    assert_eq!(
        after.cancelled_tasks - before.cancelled_tasks,
        u64::from(same_scope)
    );
    runtime.close().await.unwrap();
}
