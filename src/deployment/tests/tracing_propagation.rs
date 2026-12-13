//! Per-poll/drop Dispatch and Span propagation across Contexts and threads.

use super::support::{
    PipeProbe, ProbeSink, TraceOutput, call_on_context, capture, local, observe_on_instance,
    runtime, worker,
};
use rstest::rstest;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Semaphore, oneshot};
use vertx_rs::{
    VertxError, VertxRuntime, diagnostics::ExecutionInfo, eventbus::MessageAddress,
    eventbus::RequestAddress, eventbus::RequestOptions,
};

#[tokio::test]
async fn scoped_tracing_follows_interleaved_contexts_without_span_leaks() {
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
    let (a, first) = capture(vertx).with_subscriber(dispatch.clone()).await;
    let (b, second) = capture(vertx).with_subscriber(dispatch.clone()).await;
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let alpha = tracing::dispatcher::with_default(&dispatch, || tracing::info_span!("alpha"));
    let beta = tracing::dispatcher::with_default(&dispatch, || tracing::info_span!("beta"));
    let gate = barrier.clone();
    let aid = first.context_id;
    let ah = async {
        a.context().unwrap().spawn(async move {
            tracing::info!(probe = "alpha", "user probe before wait");
            gate.wait().await;
            assert_eq!(ExecutionInfo::current().unwrap().context_id, aid);
            tracing::info!(probe = "alpha", "user probe after wait");
            Ok(())
        })
    }
    .instrument(alpha)
    .with_subscriber(dispatch.clone())
    .await
    .unwrap();
    let bid = second.context_id;
    let bh = async {
        b.context().unwrap().spawn(async move {
            tracing::info!(probe = "beta", "user probe before wait");
            barrier.wait().await;
            assert_eq!(ExecutionInfo::current().unwrap().context_id, bid);
            tracing::info!(probe = "beta", "user probe after wait");
            Ok(())
        })
    }
    .instrument(beta)
    .with_subscriber(dispatch.clone())
    .await
    .unwrap();
    ah.await.unwrap();
    bh.await.unwrap();
    runtime.close().with_subscriber(dispatch).await.unwrap();
    let text = output.text();
    let lines: Vec<_> = text
        .lines()
        .filter(|line| line.contains("user probe"))
        .collect();
    assert_eq!(lines.len(), 4, "{text}");
    for line in lines {
        if line.contains("probe=\"alpha\"") {
            assert!(
                line.contains(&format!("context_id={aid}")) && !line.contains("beta:"),
                "{line}"
            );
        } else {
            assert!(
                line.contains(&format!("context_id={bid}")) && !line.contains("alpha:"),
                "{line}"
            );
        }
    }
    assert!(text.contains("task finished after user drop"));
    assert!(ExecutionInfo::current().is_none());
}

#[tokio::test]
async fn diagnostic_logs_separate_admission_queue_timeout_and_task_failure() {
    use tracing::instrument::WithSubscriber;
    const STAGES: MessageAddress<()> = MessageAddress::new("stages");
    const TIMED: RequestAddress<(), ()> = RequestAddress::new("stages.request");
    let output = TraceOutput::default();
    let dispatch = output.dispatch();
    async {
        use crate::eventbus::{MessageObservationMode, MessageStage};
        let runtime = VertxRuntime::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .message_observation(MessageObservationMode::Full)
            .build()
            .unwrap();
        let mut records = runtime.take_message_observer().unwrap();
        let vertx = runtime.vertx();
        let event_bus = vertx.event_bus();
        let gate = Arc::new(Semaphore::new(0));
        let (_handler, mut observed) = observe_on_instance(
            vertx,
            &STAGES,
            crate::eventbus::ConsumerOptions::new().with_max_concurrency(1),
            Some(gate.clone()),
        )
        .await;
        call_on_context(vertx, |ctx| {
            let context_handle = ctx.handle();
            ctx.vertx().event_bus().on_request(&TIMED, move |request| {
                let stopping = context_handle.wait_for_stop_signal();
                async move {
                    stopping.await;
                    drop(request);
                    Ok(())
                }
            })?;
            Ok(())
        })
        .await
        .unwrap();
        event_bus.send(&STAGES, ()).await.unwrap();
        observed.recv().await.unwrap();
        for _ in 0..256 {
            event_bus.send(&STAGES, ()).await.unwrap();
        }
        event_bus.publish(&STAGES, ()).unwrap();
        let reply = event_bus
            .request_with_options(
                &TIMED,
                (),
                RequestOptions::new().with_timeout(Duration::from_millis(5)),
            )
            .await;
        assert!(matches!(reply, Err(VertxError::RequestTimeout(_))));
        assert_eq!(vertx.diagnostics_snapshot().request_timeouts, 1);
        assert_eq!(vertx.diagnostics_snapshot().dropped_broadcast_messages, 1);
        gate.add_permits(1);
        observed.recv().await.unwrap();
        event_bus.send(&STAGES, ()).await.unwrap();
        let (ctx, _) = capture(vertx).await;

        assert!(
            ctx.context()
                .unwrap()
                .spawn(async { Err::<(), _>(VertxError::Other("diagnostic-task-error".into())) })
                .unwrap()
                .await
                .is_err()
        );
        runtime.close().await.unwrap();
        let mut stages = Vec::new();
        while let Some(batch) = records.recv_batch().await {
            stages.extend(
                batch
                    .into_iter()
                    .filter(|e| &*e.address == STAGES.address())
                    .map(|e| e.stage),
            );
        }
        assert!(
            stages
                .iter()
                .any(|stage| matches!(stage, MessageStage::Enqueued(_)))
        );
        assert!(
            stages
                .iter()
                .any(|stage| matches!(stage, MessageStage::Dequeued(_)))
        );
    }
    .with_subscriber(dispatch)
    .await;
    let text = output.text();
    assert!(
        text.lines()
            .any(|line| line.contains("request timed out") && line.contains("request_id="))
    );
    assert_eq!(
        text.lines()
            .filter(|line| line.contains("framework operation failed")
                && line.contains("source=Task")
                && line.contains("error_kind=\"other\""))
            .count(),
        1
    );
    assert!(!text.contains("diagnostic-task-error"));
    assert!(text.contains("worker_join") && text.contains("event_loop_join"));
}

#[rstest]
#[tokio::test]
async fn scoped_tracing_follows_worker_migration_and_restores_context(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    use tracing::Instrument;
    use tracing::instrument::WithSubscriber;
    let output = TraceOutput::default();
    let dispatch = output.dispatch();
    let (send, receive) = oneshot::channel();
    let ctx = vertx
        .deploy_worker(worker(move |_| async move {
            send.send(ExecutionInfo::current().unwrap()).ok();
            Ok(())
        }))
        .await
        .unwrap();
    let execution = receive.await.unwrap();
    let (send, receive) = oneshot::channel();
    let mut send = Some(send);
    let mut first = None;
    let mut delivered = false;
    let context_id = execution.context_id;
    let span = tracing::dispatcher::with_default(&dispatch, || tracing::info_span!("worker_probe"));
    let task = async {
        ctx.context().unwrap().submit(vertx_rs::stream::pipe_to(
            futures::stream::poll_fn(move |cx| {
                if delivered {
                    return std::task::Poll::Ready(None);
                }
                assert_eq!(ExecutionInfo::current().unwrap().context_id, context_id);
                let current = std::thread::current().id();
                tracing::info!(thread_id = ?current, "migration probe");
                if let Some(first) = first {
                    assert_ne!(first, current);
                    delivered = true;
                    std::task::Poll::Ready(Some(Ok(7u32)))
                } else {
                    first = Some(current);
                    send.take()
                        .unwrap()
                        .send((current, cx.waker().clone()))
                        .ok();
                    std::task::Poll::Pending
                }
            }),
            {
                let probe = Arc::new(PipeProbe::default());
                probe.ready.store(true, Ordering::SeqCst);
                ProbeSink::new(probe)
            },
        ))
    }
    .instrument(span)
    .with_subscriber(dispatch)
    .await
    .unwrap();
    let (first, wake) = receive.await.unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let (release, wait) = std::sync::mpsc::channel();
    let wait = Arc::new(Mutex::new(wait));
    let (blocked, blocking) = oneshot::channel();
    let blocked = Arc::new(Mutex::new(Some(blocked)));
    let mut jobs = Vec::new();
    for _ in 0..2 {
        let (barrier, wait, blocked) = (barrier.clone(), wait.clone(), blocked.clone());
        jobs.push(
            vertx
                .spawn_blocking(move || {
                    barrier.wait();
                    if std::thread::current().id() == first {
                        blocked.lock().unwrap().take().unwrap().send(()).ok();
                        wait.lock().unwrap().recv().unwrap();
                    }
                })
                .unwrap(),
        );
    }
    blocking.await.unwrap();
    wake.wake();
    let result = tokio::time::timeout(Duration::from_secs(2), task).await;
    release.send(()).unwrap();
    result.unwrap().unwrap().unwrap();
    for job in jobs {
        job.await.unwrap();
    }
    runtime.close().await.unwrap();
    let text = output.text();
    let lines: Vec<_> = text
        .lines()
        .filter(|line| line.contains("migration probe"))
        .collect();
    assert_eq!(lines.len(), 2, "{text}");
    for line in lines {
        assert!(
            line.contains("worker_probe:") && line.contains(&format!("context_id={context_id}")),
            "{line}"
        );
    }
    assert!(ExecutionInfo::current().is_none());
}

#[rstest]
#[tokio::test]
async fn message_span_names_receiving_context_separately_from_sender_ancestry(
    runtime: VertxRuntime,
) {
    let vertx = runtime.vertx();
    use tracing::instrument::WithSubscriber;
    const TRACE_HOP: RequestAddress<(), ()> = RequestAddress::new("trace-hop");
    let output = TraceOutput::default();
    let dispatch = output.dispatch();
    let (send, receive) = oneshot::channel();
    vertx
        .deploy(local(move |ctx| async move {
            let id = ExecutionInfo::current().unwrap().context_id;
            send.send(id).ok();
            ctx.vertx()
                .event_bus()
                .on_request(&TRACE_HOP, move |request| {
                    assert_eq!(ExecutionInfo::current().unwrap().context_id, id);
                    tracing::info!("receiver execution probe");
                    request.reply(())
                })?;
            Ok(())
        }))
        .with_subscriber(dispatch.clone())
        .await
        .unwrap();
    let receiver_id = receive.await.unwrap();
    let (source, execution) = capture(vertx).with_subscriber(dispatch.clone()).await;
    assert_ne!(execution.context_id, receiver_id);
    let event_bus = vertx.event_bus();
    let task = async {
        source
            .context()
            .unwrap()
            .spawn(async move { event_bus.request(&TRACE_HOP, ()).await })
    }
    .with_subscriber(dispatch)
    .await
    .unwrap();
    task.await.unwrap();
    runtime.close().await.unwrap();
    let text = output.text();
    let line = text
        .lines()
        .find(|line| line.contains("receiver execution probe"))
        .unwrap();
    let handler_fields = line
        .split("message_handler{")
        .nth(1)
        .unwrap()
        .split('}')
        .next()
        .unwrap();
    assert!(
        handler_fields.contains(&format!("context_id={receiver_id}")),
        "{line}"
    );
    assert!(handler_fields.contains("task_id=task#"), "{line}");
}
