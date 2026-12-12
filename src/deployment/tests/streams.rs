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
    ExecutionInfo, MessageAddress, VertxError, VertxRuntime, eventbus::ConsumerOptions,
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
    let vx = runtime.vertx();
    let a = capture(vx).with_subscriber(dispatch.clone()).await;
    let b = capture(vx).with_subscriber(dispatch.clone()).await;
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let mut tasks = Vec::new();
    for (ctx, execution) in [a, b] {
        let id = execution.context_id;
        let span = tracing::dispatcher::with_default(
            &dispatch,
            || tracing::info_span!("local_pipe", owner = %id),
        );
        let gate = barrier.clone();
        let vertx = vx.clone();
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
                        vertx.spawn_local(async move {
                            vertx_rs::pipe_to(source, sink).await?;
                            assert_eq!(local.get(), 4);
                            assert_eq!(*probe.values.lock().unwrap(), vec![1, 2]);
                            Ok(())
                        })?
                    };
                    child.await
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
    let vx = runtime.vertx();
    const BLOCKED_SEND: MessageAddress<u32> = MessageAddress::new("blocked-send");
    struct DropContext {
        expected: vertx_rs::ContextId,
        dropped: Arc<AtomicUsize>,
    }
    impl Drop for DropContext {
        fn drop(&mut self) {
            assert_eq!(ExecutionInfo::current().unwrap().context_id, self.expected);
            self.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }
    let (ctx, execution) = capture(vx).await;
    let bus = vx.event_bus();
    let gate = Arc::new(Semaphore::new(0));
    let (_handler, mut observed) = observe_on_instance(
        vx,
        bus.consumer_with(
            &BLOCKED_SEND,
            ConsumerOptions::new()
                .with_capacity(1)
                .with_max_in_flight(1),
        )
        .unwrap(),
        Some(gate.clone()),
    )
    .await;
    bus.send(&BLOCKED_SEND, 0).await.unwrap();
    assert_eq!(observed.recv().await.unwrap().into_body(), 0);
    bus.send(&BLOCKED_SEND, 1).await.unwrap();
    let (notify_waiting, waiting) = oneshot::channel();
    let dropped = Arc::new(AtomicUsize::new(0));
    let probe = DropContext {
        expected: execution.context_id,
        dropped: dropped.clone(),
    };
    let sender_bus = bus.clone();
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
    assert_eq!(vx.diagnostics().waiting_senders, 1);
    task.cancel();
    assert!(matches!(task.await, Err(VertxError::TaskCancelled)));
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    assert_eq!(vx.diagnostics().waiting_senders, 0);
    tokio::time::pause();
    {
        let mut sending = std::pin::pin!(tokio::time::timeout(
            Duration::from_millis(5),
            bus.send(&BLOCKED_SEND, 3),
        ));
        assert!(futures::poll!(sending.as_mut()).is_pending());
        assert_eq!(vx.diagnostics().waiting_senders, 1);
        assert!(sending.await.is_err());
    }
    tokio::time::resume();
    let snapshot = vx.diagnostics();
    assert_eq!((snapshot.waiting_senders, snapshot.reserved_slots), (0, 0));
    gate.add_permits(1);
    assert_eq!(observed.recv().await.unwrap().into_body(), 1);
    assert_eq!(vx.diagnostics().queued_messages, 0);
    gate.add_permits(1);
    runtime.close().await.unwrap();
}

#[rstest]
#[case::own_scope_cancelled(true)]
#[case::foreign_source_failed(false)]
#[tokio::test]
async fn pipe_distinguishes_own_shutdown_from_foreign_source_failure(
    #[case] same_scope: bool,
    runtime: VertxRuntime,
) {
    let vx = runtime.vertx();
    let (owner, _) = capture(vx).await;
    let source = if same_scope {
        owner.clone()
    } else {
        capture(vx).await.0
    };
    let instance = vx.clone();
    let stopping = source
        .context()
        .unwrap()
        .spawn(async move { Ok(instance.stopping()) })
        .unwrap()
        .await
        .unwrap();
    let source_id = source.id();
    let stream = futures::stream::once(async move {
        stopping.await;
        Err(VertxError::DeploymentTerminated(source_id))
    });
    let probe = Arc::new(PipeProbe::default());
    probe.ready.store(true, Ordering::SeqCst);
    let calls = Arc::new(AtomicUsize::new(0));
    let hook = calls.clone();
    owner
        .set_exception_handler(move |_| {
            hook.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
    let before = vx.diagnostics();
    let task = owner
        .context()
        .unwrap()
        .spawn(vertx_rs::pipe_to(stream, ProbeSink::new(probe.clone())))
        .unwrap();
    owner
        .context()
        .unwrap()
        .spawn(async { Ok(()) })
        .unwrap()
        .await
        .unwrap();
    source.stop().await.unwrap();
    assert!(matches!(task.await, Err(VertxError::DeploymentTerminated(id)) if id == source.id()));
    assert_eq!(calls.load(Ordering::SeqCst), usize::from(!same_scope));
    assert_eq!(*probe.calls.lock().unwrap(), vec!["close"]);
    let after = vx.diagnostics();
    assert_eq!(after.failed - before.failed, u64::from(!same_scope));
    assert_eq!(after.cancelled - before.cancelled, u64::from(same_scope));
    runtime.close().await.unwrap();
}
