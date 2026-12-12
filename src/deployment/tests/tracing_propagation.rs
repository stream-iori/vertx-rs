//! Per-poll/drop Dispatch and Span propagation across Contexts and threads.

use super::support::{
    PipeProbe, ProbeSink, TraceOutput, call_on_context, capture, local, observe_on_instance,
    runtime, worker,
};
use rstest::rstest;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Semaphore, oneshot};
use vertx_rs::{
    ExecutionInfo, MessageAddress, RequestAddress, VertxError, VertxRuntime,
    eventbus::RequestOptions,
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
    let vx = runtime.vertx();
    let (a, first) = capture(vx).with_subscriber(dispatch.clone()).await;
    let (b, second) = capture(vx).with_subscriber(dispatch.clone()).await;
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
async fn diagnostic_logs_separate_admission_queue_timeout_and_user_hook() {
    use tracing::instrument::WithSubscriber;
    const STAGES: MessageAddress<()> = MessageAddress::new("stages");
    const TIMED: RequestAddress<(), ()> = RequestAddress::new("stages.request");
    let output = TraceOutput::default();
    let dispatch = output.dispatch();
    async {
        use crate::eventbus::{MessageStage, MessageTracing};
        let runtime = VertxRuntime::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .message_tracing(MessageTracing::Full)
            .build()
            .unwrap();
        let mut records = runtime.take_message_traces().unwrap();
        let vx = runtime.vertx();
        let bus = vx.event_bus();
        let gate = Arc::new(Semaphore::new(0));
        let (_handler, mut observed) = observe_on_instance(
            vx,
            bus.consumer_with(
                &STAGES,
                crate::eventbus::ConsumerOptions::new().with_max_in_flight(1),
            )
            .unwrap(),
            Some(gate.clone()),
        )
        .await;
        call_on_context(vx, |vertx| {
            vertx
                .event_bus()
                .request_consumer(&TIMED)?
                .handler(move |request| {
                    let stopping = vertx.stopping();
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
        bus.send(&STAGES, ()).await.unwrap();
        observed.recv().await.unwrap();
        for _ in 0..256 {
            bus.send(&STAGES, ()).await.unwrap();
        }
        bus.publish(&STAGES, ()).unwrap();
        let reply = bus
            .request_with(
                &TIMED,
                (),
                RequestOptions::new().with_timeout(Duration::from_millis(5)),
            )
            .await;
        assert!(matches!(reply, Err(VertxError::Timeout(_))));
        assert_eq!(vx.diagnostics().request_timeouts, 1);
        assert_eq!(vx.diagnostics().broadcast_dropped, 1);
        gate.add_permits(1);
        observed.recv().await.unwrap();
        bus.send(&STAGES, ()).await.unwrap();
        let (ctx, _) = capture(vx).await;
        let hook = Arc::new(AtomicUsize::new(0));
        let calls = hook.clone();
        ctx.set_exception_handler(move |_| {
            calls.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
        assert!(
            ctx.context()
                .unwrap()
                .spawn(async { Err::<(), _>(VertxError::Other("diagnostic-hook-error".into())) })
                .unwrap()
                .await
                .is_err()
        );
        assert_eq!(hook.load(Ordering::SeqCst), 1);
        runtime.close().await.unwrap();
        let mut stages = Vec::new();
        while let Some(batch) = records.recv().await {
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
                && line.contains("diagnostic-hook-error"))
            .count(),
        1
    );
    assert!(text.contains("worker_join") && text.contains("event_loop_join"));
}

#[rstest]
#[tokio::test]
async fn scoped_tracing_follows_worker_migration_and_restores_context(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    use tracing::Instrument;
    use tracing::instrument::WithSubscriber;
    let output = TraceOutput::default();
    let dispatch = output.dispatch();
    let (send, receive) = oneshot::channel();
    let ctx = vx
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
        ctx.members()[0].context().unwrap().spawn(vertx_rs::pipe_to(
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
        jobs.push(tokio::spawn(vx.execute_blocking_with(
            move || {
                barrier.wait();
                if std::thread::current().id() == first {
                    blocked.lock().unwrap().take().unwrap().send(()).ok();
                    wait.lock().unwrap().recv().unwrap();
                }
                Ok(())
            },
            false,
        )));
    }
    blocking.await.unwrap();
    wake.wake();
    let result = tokio::time::timeout(Duration::from_secs(2), task).await;
    release.send(()).unwrap();
    result.unwrap().unwrap();
    for job in jobs {
        job.await.unwrap().unwrap();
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
    let vx = runtime.vertx();
    use tracing::instrument::WithSubscriber;
    const TRACE_HOP: RequestAddress<(), ()> = RequestAddress::new("trace-hop");
    let output = TraceOutput::default();
    let dispatch = output.dispatch();
    let (send, receive) = oneshot::channel();
    vx.deploy(local(move |vertx| async move {
        let id = ExecutionInfo::current().unwrap().context_id;
        send.send(id).ok();
        vertx
            .event_bus()
            .request_consumer(&TRACE_HOP)?
            .handler(move |request| {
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
    let (source, execution) = capture(vx).with_subscriber(dispatch.clone()).await;
    assert_ne!(execution.context_id, receiver_id);
    let bus = vx.event_bus();
    let task = async {
        source
            .context()
            .unwrap()
            .spawn(async move { bus.request(&TRACE_HOP, ()).await })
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
