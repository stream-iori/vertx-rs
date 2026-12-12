//! Observation backpressure, sampling, timing and shutdown.
use super::support::{call_on_context, start_local};
use std::num::NonZeroU32;
use std::time::Duration;
use vertx_rs::{
    MessageAddress, RequestAddress, VertxRuntime,
    eventbus::{MessageStage, MessageTracing, ReplyOutcome},
};

const IN: MessageAddress<usize> = MessageAddress::new("in");
const ECHO: RequestAddress<usize, usize> = RequestAddress::new("echo");

fn observed(mode: MessageTracing) -> VertxRuntime {
    VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .message_tracing(mode)
        .build()
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn partial_batches_flush_while_waiting_and_survive_recv_cancellation() {
    let rt = observed(MessageTracing::Full);
    let mut reader = rt.take_message_traces().unwrap();
    assert!(rt.take_message_traces().is_none());
    let vx = rt.vertx();
    let (_, _inbox) = start_local(vx, |v| async move { v.event_bus().subscribe(&IN) }).await;
    vx.event_bus().send(&IN, 1).await.unwrap();
    assert!(futures::poll!(std::pin::pin!(reader.recv())).is_pending());
    tokio::time::advance(Duration::from_millis(99)).await;
    assert!(futures::poll!(std::pin::pin!(reader.recv())).is_pending());
    tokio::time::advance(Duration::from_millis(2)).await;
    let batch = tokio::time::timeout(Duration::from_millis(2), reader.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(batch.len(), 1);
    assert!(matches!(batch[0].stage, MessageStage::Enqueued(_)));
    assert_eq!(&*batch[0].address, IN.address());
    assert!(!batch[0].request);
    assert_eq!(batch[0].instance_id, vx.diagnostics().instance_id);
    tokio::time::resume();
    rt.close().await.unwrap();
    assert!(reader.recv().await.is_none());
}

#[tokio::test]
async fn requests_share_one_sampling_decision_across_all_stages() {
    let rt = observed(MessageTracing::Sampled {
        every: NonZeroU32::new(3).unwrap(),
    });
    let mut reader = rt.take_message_traces().unwrap();
    let vx = rt.vertx();
    let service = call_on_context(vx, |v| v.event_bus().respond(&ECHO, |i| async move { i }))
        .await
        .unwrap();
    for i in 0..7 {
        assert_eq!(vx.event_bus().request(&ECHO, i).await.unwrap(), i);
    }
    service.unregister().await.unwrap();
    rt.close().await.unwrap();
    let mut chains = std::collections::HashMap::new();
    while let Some(batch) = reader.recv().await {
        for record in batch {
            assert!(record.request);
            assert_eq!(&*record.address, ECHO.address());
            chains
                .entry(record.message_id)
                .or_insert_with(Vec::new)
                .push(record.stage);
        }
    }
    assert_eq!(vx.diagnostics().dropped_message_traces, 0);
    assert_eq!(chains.len(), 3);
    for stages in chains.values() {
        assert_eq!(stages.len(), 5);
        assert!(
            stages
                .iter()
                .any(|s| matches!(s, MessageStage::Enqueued(_)))
        );
        assert!(
            stages
                .iter()
                .any(|s| matches!(s, MessageStage::Dequeued(_)))
        );
        assert!(
            stages
                .iter()
                .any(|s| matches!(s, MessageStage::Processed(_)))
        );
        assert!(stages.contains(&MessageStage::Reply(ReplyOutcome::Sent)));
        assert!(stages.contains(&MessageStage::Reply(ReplyOutcome::Received)));
    }
}

#[tokio::test]
async fn slow_and_disconnected_exporters_lose_only_observations() {
    const COUNT: usize = 6000;
    let rt = observed(MessageTracing::Full);
    let mut reader = rt.take_message_traces().unwrap();
    let vx = rt.vertx();
    let (_, inbox) = start_local(vx, |v| async move {
        v.event_bus().subscribe_with(&IN, COUNT + 1)
    })
    .await;
    let sender = vx.event_bus().sender(&IN);
    for i in 0..COUNT {
        sender.try_send(i).unwrap();
    }
    let stats = vx.diagnostics();
    assert_eq!(stats.queued_messages, COUNT);
    assert!(stats.dropped_message_traces > 0);
    assert_eq!(reader.recv().await.unwrap().len(), 64);
    drop(reader);
    sender.send(COUNT).await.unwrap();
    let stats = vx.diagnostics();
    assert_eq!(stats.dropped_message_traces, (COUNT + 1 - 64) as u64);
    assert_eq!(stats.queued_messages, COUNT + 1);
    assert_eq!(stats.rejected_try_sends, 0);
    rt.close().await.unwrap();
    drop(inbox);
}

#[tokio::test]
async fn a_full_trace_channel_cannot_hold_shutdown_open() {
    let rt = observed(MessageTracing::Full);
    let mut reader = rt.take_message_traces().unwrap();
    let vx = rt.vertx();
    let (_, inbox) = start_local(
        vx,
        |v| async move { v.event_bus().subscribe_with(&IN, 5000) },
    )
    .await;
    for i in 0..5000 {
        vx.event_bus().send(&IN, i).await.unwrap();
    }
    tokio::time::timeout(Duration::from_secs(3), rt.close())
        .await
        .unwrap()
        .unwrap();
    let mut count = 0;
    while let Some(batch) = reader.recv().await {
        assert!((1..=64).contains(&batch.len()));
        count += batch.len();
    }
    assert_eq!(count, 64 * 64);
    assert_eq!(count as u64 + vx.diagnostics().dropped_message_traces, 5000);
    drop(inbox);
}
