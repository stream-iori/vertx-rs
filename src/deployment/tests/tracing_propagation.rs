//! Per-poll/drop Dispatch and Span propagation across Contexts and threads.

use super::support::{TraceOutput, call_on_context, capture, local, observe_on_instance};
use rstest::rstest;

use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Semaphore, oneshot};
use vertx_rs::diagnostics::ExecutionInfo;
use vertx_rs::eventbus::{MessageAddress, RequestAddress, RequestOptions};
use vertx_rs::{Vertx, VertxError};

#[rstest::fixture]
fn vertx() -> Vertx {
    Vertx::builder()
        .event_loop_threads(2)
        .diagnostics(crate::DiagnosticsOptions::default().with_task_spans(true))
        .build()
        .unwrap()
}

#[tokio::test]
async fn scoped_tracing_follows_interleaved_contexts_without_span_leaks() {
    use tracing::Instrument;
    use tracing::instrument::WithSubscriber;
    let output = TraceOutput::default();
    let dispatch = output.dispatch();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .diagnostics(crate::DiagnosticsOptions::default().with_task_spans(true))
        .build()
        .unwrap();
    let (a, first) = capture(&vertx).with_subscriber(dispatch.clone()).await;
    let (b, second) = capture(&vertx).with_subscriber(dispatch.clone()).await;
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
    vertx.close().with_subscriber(dispatch).await.unwrap();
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
    for message in [
        "task submitted",
        "task poll",
        "task dequeued for poll",
        "task finished after user drop",
    ] {
        assert!(!text.contains(message), "{text}");
    }
    assert!(ExecutionInfo::current().is_none());
}

#[tokio::test]
async fn timeouts_and_drops_only_count_while_task_failures_still_log() {
    use tracing::instrument::WithSubscriber;
    const STAGES: MessageAddress<()> = MessageAddress::new("stages");
    const TIMED: RequestAddress<(), ()> = RequestAddress::new("stages.request");
    let output = TraceOutput::default();
    let dispatch = output.dispatch();
    async {
        let vertx = Vertx::builder().event_loop_threads(1).build().unwrap();
        let event_bus = vertx.event_bus();
        let gate = Arc::new(Semaphore::new(0));
        let (_handler, mut observed) = observe_on_instance(
            &vertx,
            &STAGES,
            crate::eventbus::ConsumerOptions::new().with_max_concurrency(1),
            Some(gate.clone()),
        )
        .await;
        call_on_context(&vertx, |ctx| {
            let context_handle = ctx.handle();
            ctx.event_bus().consumer(&TIMED)?.register(move |request| {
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
        let (ctx, _) = capture(&vertx).await;

        assert!(
            ctx.context()
                .unwrap()
                .spawn(async { Err::<(), _>(VertxError::other("diagnostic-task-error")) })
                .unwrap()
                .await
                .is_err()
        );
        vertx.close().await.unwrap();
    }
    .with_subscriber(dispatch)
    .await;
    let text = output.text();
    assert!(!text.contains("request timed out"), "{text}");
    assert!(!text.contains("broadcast delivery dropped"), "{text}");
    assert_eq!(
        text.lines()
            .filter(|line| line.contains("framework operation failed")
                && line.contains("source=Task")
                && line.contains("error_kind=\"other\""))
            .count(),
        1
    );
    assert!(!text.contains("diagnostic-task-error"));
    assert!(text.contains("blocking_join") && text.contains("event_loop_join"));
}

#[rstest]
#[tokio::test]
async fn request_handler_logs_use_the_receiving_task_context(vertx: Vertx) {
    use tracing::instrument::WithSubscriber;
    const TRACE_HOP: RequestAddress<(), ()> = RequestAddress::new("trace-hop");
    let output = TraceOutput::default();
    let dispatch = output.dispatch();
    let (send, receive) = oneshot::channel();
    vertx
        .deploy(local(move |ctx| async move {
            let id = ExecutionInfo::current().unwrap().context_id;
            send.send(id).ok();
            ctx.event_bus()
                .consumer(&TRACE_HOP)?
                .register(move |request| {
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
    let (source, execution) = capture(&vertx).with_subscriber(dispatch.clone()).await;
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
    vertx.close().await.unwrap();
    let text = output.text();
    let line = text
        .lines()
        .find(|line| line.contains("receiver execution probe"))
        .unwrap();
    assert!(
        line.contains(&format!("context_id={receiver_id}")),
        "{line}"
    );
    assert!(line.contains("task_id=task#"), "{line}");
    assert!(
        !line.contains("message_handler{") && !line.contains("message_id="),
        "{line}"
    );
}
