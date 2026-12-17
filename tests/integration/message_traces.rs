//! Observation backpressure, sampling, timing and shutdown.
use super::support::{call_on_context, start_local};
use std::num::NonZeroU32;
use std::time::Duration;
use vertx_rs::{
    Vertx, VertxError,
    eventbus::{
        MessageAddress, MessageObservationMode, MessageStage, ReplyOutcome, RequestAddress,
    },
};

const IN: MessageAddress<usize> = MessageAddress::new("in");
const ECHO: RequestAddress<usize, usize> = RequestAddress::new("echo");

fn observed(mode: MessageObservationMode) -> Vertx {
    Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .message_observation(mode)
        .build()
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn partial_batches_flush_while_waiting_and_survive_recv_cancellation() {
    let vertx = observed(MessageObservationMode::Full);
    let mut reader = vertx.take_message_observer().unwrap();
    assert!(vertx.take_message_observer().is_none());
    let (_, _inbox) = start_local(&vertx, |ctx| async move {
        ctx.vertx().event_bus().receiver(&IN)
    })
    .await;
    vertx.event_bus().send(&IN, 1).await.unwrap();
    assert!(futures::poll!(std::pin::pin!(reader.recv_batch())).is_pending());
    tokio::time::advance(Duration::from_millis(99)).await;
    assert!(futures::poll!(std::pin::pin!(reader.recv_batch())).is_pending());
    tokio::time::advance(Duration::from_millis(2)).await;
    let batch = tokio::time::timeout(Duration::from_millis(2), reader.recv_batch())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(batch.len(), 1);
    assert!(matches!(batch[0].stage, MessageStage::Enqueued(_)));
    assert_eq!(&*batch[0].address, IN.address());
    assert!(!batch[0].is_request);
    assert_eq!(
        batch[0].instance_id,
        vertx.diagnostics_snapshot().instance_id
    );
    tokio::time::resume();
    vertx.close().await.unwrap();
    assert!(reader.recv_batch().await.is_none());
}

#[tokio::test]
async fn requests_share_one_sampling_decision_across_all_stages() {
    let vertx = observed(MessageObservationMode::Sampled {
        every: NonZeroU32::new(3).unwrap(),
    });
    let mut reader = vertx.take_message_observer().unwrap();
    let service = call_on_context(&vertx, |ctx| {
        ctx.vertx()
            .event_bus()
            .consumer(&ECHO)?
            .register(|request| async move {
                let (body, reply_sender) = request.into_body_and_reply();
                reply_sender.send(body)
            })
    })
    .await
    .unwrap();
    for i in 0..7 {
        assert_eq!(vertx.event_bus().request(&ECHO, i).await.unwrap(), i);
    }
    service.unsubscribe().await.unwrap();
    vertx.close().await.unwrap();
    let mut chains = std::collections::HashMap::new();
    while let Some(batch) = reader.recv_batch().await {
        for record in batch {
            assert!(record.is_request);
            assert_eq!(&*record.address, ECHO.address());
            chains
                .entry(record.message_id)
                .or_insert_with(Vec::new)
                .push(record.stage);
        }
    }
    assert_eq!(vertx.diagnostics_snapshot().dropped_message_observations, 0);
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
async fn traces_distinguish_rejections_from_failed_delivery_to_a_closed_request() {
    use futures::FutureExt;

    let vertx = observed(MessageObservationMode::Full);
    let mut reader = vertx.take_message_observer().unwrap();
    start_local(&vertx, |ctx| async move {
        let event_bus = ctx.vertx().event_bus();
        event_bus
            .consumer(&ECHO)?
            .register(|request| request.fail(400, "invalid"))?;

        // Both requests run on this EventLoop. Only the second caller waits for the rejection.
        assert!(event_bus.request(&ECHO, 1).now_or_never().is_none());
        assert!(matches!(
            event_bus.request(&ECHO, 2).await,
            Err(VertxError::RequestRejected { code: 400, .. })
        ));
        Ok(())
    })
    .await;
    vertx.close().await.unwrap();

    let mut replies = Vec::new();
    while let Some(batch) = reader.recv_batch().await {
        for record in batch {
            if let MessageStage::Reply(outcome) = record.stage {
                replies.push(outcome);
            }
        }
    }
    assert_eq!(replies.len(), 2);
    assert!(replies.contains(&ReplyOutcome::Closed));
    assert!(replies.contains(&ReplyOutcome::RequestRejected));
    assert_eq!(vertx.diagnostics_snapshot().late_replies, 1);
}

#[tokio::test]
async fn slow_and_disconnected_exporters_lose_only_observations() {
    const COUNT: usize = 6000;
    let vertx = observed(MessageObservationMode::Full);
    let mut reader = vertx.take_message_observer().unwrap();
    let (_, inbox) = start_local(&vertx, |ctx| async move {
        ctx.vertx()
            .event_bus()
            .receiver_with_capacity(&IN, COUNT + 1)
    })
    .await;
    let sender = vertx.event_bus().sender(&IN);
    for i in 0..COUNT {
        sender.try_send(i).unwrap();
    }
    let stats = vertx.diagnostics_snapshot();
    assert_eq!(stats.queued_messages, COUNT);
    assert!(stats.dropped_message_observations > 0);
    assert_eq!(reader.recv_batch().await.unwrap().len(), 64);
    drop(reader);
    sender.send(COUNT).await.unwrap();
    let stats = vertx.diagnostics_snapshot();
    assert_eq!(stats.dropped_message_observations, (COUNT + 1 - 64) as u64);
    assert_eq!(stats.queued_messages, COUNT + 1);
    assert_eq!(stats.rejected_try_sends, 0);
    vertx.close().await.unwrap();
    drop(inbox);
}

#[tokio::test]
async fn a_full_trace_channel_cannot_hold_shutdown_open() {
    let vertx = observed(MessageObservationMode::Full);
    let mut reader = vertx.take_message_observer().unwrap();
    let (_, inbox) = start_local(&vertx, |ctx| async move {
        ctx.vertx().event_bus().receiver_with_capacity(&IN, 5000)
    })
    .await;
    for i in 0..5000 {
        vertx.event_bus().send(&IN, i).await.unwrap();
    }
    tokio::time::timeout(Duration::from_secs(3), vertx.close())
        .await
        .unwrap()
        .unwrap();
    let mut count = 0;
    while let Some(batch) = reader.recv_batch().await {
        assert!((1..=64).contains(&batch.len()));
        count += batch.len();
    }
    assert_eq!(count, 64 * 64);
    assert_eq!(
        count as u64 + vertx.diagnostics_snapshot().dropped_message_observations,
        5000
    );
    drop(inbox);
}
