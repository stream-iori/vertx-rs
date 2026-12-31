use crate::support::{call_on_context, observe, observe_on_instance, observe_serial, vertx};
use rstest::rstest;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::{Semaphore, mpsc, oneshot};
use vertx_rs::Vertx;
use vertx_rs::diagnostics::DiagnosticsOptions;
use vertx_rs::eventbus::{MessageAddress, PublishReport, Subscription};

#[rstest]
#[tokio::test]
async fn sender_broadcast_follows_subscribers_and_isolates_header_changes(vertx: Vertx) {
    const ADDRESS: MessageAddress<u8> = MessageAddress::new("sender.broadcast");
    let bus = vertx.event_bus();
    let (first, mut a) = observe_on_instance(&vertx, &ADDRESS).await;
    let sender = bus.sender(&ADDRESS).with_header("tag", "base");
    assert_eq!(sender.publish(0).unwrap().enqueued, 1);
    assert_eq!(a.recv().await.unwrap().into_body(), 0);
    let (second, mut b) = observe_on_instance(&vertx, &ADDRESS).await;
    assert_eq!(sender.publish(1).unwrap().enqueued, 2);
    let (_, mut headers) = a.recv().await.unwrap().into_parts();
    let other = b.recv().await.unwrap();
    assert!(std::ptr::eq(
        headers.get("tag").unwrap(),
        other.headers().get("tag").unwrap()
    ));
    headers.insert("tag", "local");
    assert_eq!(headers.get("tag"), Some("local"));
    assert_eq!(other.headers().get("tag"), Some("base"));
    first.unsubscribe().await.unwrap();
    let extra = sender.clone().with_header("tag", "extra");
    assert_eq!(extra.publish(2).unwrap().enqueued, 1);
    assert!(
        b.recv()
            .await
            .unwrap()
            .headers()
            .get_all("tag")
            .eq(["base", "extra"])
    );
    second.unsubscribe().await.unwrap();
    assert_eq!(sender.publish(3).unwrap(), PublishReport::default());
    let (_, mut rebound) = observe_on_instance(&vertx, &ADDRESS).await;
    assert_eq!(sender.publish(4).unwrap().enqueued, 1);
    let message = rebound.recv().await.unwrap();
    assert_eq!(*message.body(), 4);
    assert!(message.headers().iter().eq([("tag", "base")]));
    vertx.close().await.unwrap();
    assert!(matches!(
        sender.publish(5),
        Err(vertx_rs::VertxError::VertxClosed)
    ));
}

#[rstest]
#[tokio::test]
async fn broadcast_and_round_robin_use_the_same_subscribers(vertx: Vertx) {
    struct Reading {
        value: u32,
        clones: Arc<AtomicUsize>,
    }
    impl Clone for Reading {
        fn clone(&self) -> Self {
            self.clones.fetch_add(1, Ordering::SeqCst);
            Self {
                value: self.value,
                clones: self.clones.clone(),
            }
        }
    }

    const ADDRESS: MessageAddress<Reading> = MessageAddress::new("typed-broadcast");
    let event_bus = vertx.event_bus();
    let gate = Arc::new(Semaphore::new(0));
    let (_full, mut full) = observe_serial(&vertx, &ADDRESS, 1, gate.clone()).await;
    let clones = Arc::new(AtomicUsize::new(0));
    event_bus
        .publish(
            &ADDRESS,
            Reading {
                value: 0,
                clones: clones.clone(),
            },
        )
        .unwrap();
    assert_eq!(full.recv().await.unwrap().body().value, 0);
    clones.store(0, Ordering::SeqCst);
    let (_ready, mut ready) = observe_on_instance(&vertx, &ADDRESS).await;
    let reading = |value| Reading {
        value,
        clones: clones.clone(),
    };
    assert_eq!(
        event_bus
            .sender(&ADDRESS)
            .with_header("x", "1")
            .with_header("y", "2")
            .with_header("x", "3")
            .publish(reading(1))
            .unwrap(),
        PublishReport {
            enqueued: 2,
            dropped: 0
        },
    );
    let expected = [("x", "1"), ("y", "2"), ("x", "3")];
    let first = ready.recv().await.unwrap();
    assert_eq!(first.body().value, 1);
    assert!(first.headers().iter().eq(expected));
    let report = event_bus
        .sender(&ADDRESS)
        .with_header("path", "publish")
        .publish(reading(2))
        .unwrap();
    assert_eq!(
        report,
        PublishReport {
            enqueued: 1,
            dropped: 1
        }
    );
    let (body, headers) = ready.recv().await.unwrap().into_parts();
    assert_eq!(body.value, 2);
    assert_eq!(headers.get("path"), Some("publish"));
    assert_eq!(clones.load(Ordering::SeqCst), 3);
    assert_eq!(vertx.diagnostics_snapshot().dropped_broadcast_messages, 1);

    // Repeated polls keep waiting on the first consumer's full mailbox.
    let mut sending = std::pin::pin!(event_bus.send(&ADDRESS, reading(3)));
    assert!(futures::poll!(sending.as_mut()).is_pending());
    assert!(futures::poll!(sending.as_mut()).is_pending());
    assert_eq!(vertx.diagnostics_snapshot().waiting_senders, 1);
    event_bus.send(&ADDRESS, reading(4)).await.unwrap();
    assert_eq!(ready.recv().await.unwrap().body().value, 4);

    gate.add_permits(1);
    let second = full.recv().await.unwrap();
    assert_eq!(second.body().value, 1);
    assert!(second.headers().iter().eq(expected));
    sending.await.unwrap();
    gate.add_permits(1);
    assert_eq!(full.recv().await.unwrap().body().value, 3);
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn publish_reports_admission_with_diagnostics_disabled() {
    const BROADCAST: MessageAddress<u32> = MessageAddress::new("broadcast");
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .diagnostics(DiagnosticsOptions::default().with_enabled(false))
        .build()
        .unwrap();
    let event_bus = vertx.event_bus();
    assert_eq!(
        event_bus.publish(&BROADCAST, 1).unwrap(),
        PublishReport::default()
    );
    let (enqueued, dropped, mut observed) = call_on_context(&vertx, |ctx| {
        let event_bus = ctx.event_bus();
        let (_task, observed) = observe(
            ctx.event_bus()
                .consumer(&BROADCAST)?
                .queue_capacity(1)
                .max_concurrency(1),
            None,
        )?;
        // Synchronous sends in the registration poll happen before the handler runs.
        Ok((
            event_bus.publish(&BROADCAST, 1)?,
            event_bus.publish(&BROADCAST, 2)?,
            observed,
        ))
    })
    .await
    .unwrap();
    assert_eq!(
        enqueued,
        PublishReport {
            enqueued: 1,
            dropped: 0
        }
    );
    assert_eq!(
        dropped,
        PublishReport {
            enqueued: 0,
            dropped: 1
        }
    );
    assert_eq!(observed.recv().await.unwrap().into_body(), 1);
    assert_eq!(vertx.diagnostics_snapshot().dropped_broadcast_messages, 0);
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn publish_skips_only_full_mailboxes(vertx: Vertx) {
    const ADDRESS: MessageAddress<u32> = MessageAddress::new("bounded-publish");
    let event_bus = vertx.event_bus();
    let (entered, started) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    let (report, mut observed) = mpsc::unbounded_channel();
    call_on_context(&vertx, move |ctx| {
        let mut signals = Some((entered, gate));
        ctx.event_bus()
            .consumer(&ADDRESS)?
            .queue_capacity(1)
            .max_concurrency(1)
            .register(move |message| {
                let signals = signals.take();
                let report = report.clone();
                async move {
                    if let Some((entered, gate)) = signals {
                        entered.send(()).unwrap();
                        gate.await.unwrap();
                    }
                    report.send(message.into_body()).unwrap();
                    Ok(())
                }
            })?;
        Ok(())
    })
    .await
    .unwrap();

    event_bus.send(&ADDRESS, 1).await.unwrap();
    started.await.unwrap();
    assert_eq!(event_bus.publish(&ADDRESS, 2).unwrap().enqueued, 1);
    assert_eq!(event_bus.publish(&ADDRESS, 99).unwrap().dropped, 1);
    release.send(()).unwrap();
    assert_eq!(observed.recv().await, Some(1));
    assert_eq!(observed.recv().await, Some(2));

    let (_subscription, mut other) = observe_on_instance(&vertx, &ADDRESS).await;
    assert_eq!(event_bus.publish(&ADDRESS, 3).unwrap().enqueued, 2);
    assert_eq!(observed.recv().await, Some(3));
    assert_eq!(other.recv().await.unwrap().into_body(), 3);
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn publish_rechecks_admission_after_reentrant_clone(
    vertx: Vertx,
    #[values(false, true)] prebound: bool,
) {
    // Clone is user code and may revoke the reservation before commit.
    struct Revoke {
        vertx: Vertx,
        subscription: Subscription,
    }
    impl Clone for Revoke {
        fn clone(&self) -> Self {
            assert_eq!(self.vertx.diagnostics_snapshot().reserved_slots, 1);
            self.subscription.begin_unsubscribe();
            Self {
                vertx: self.vertx.clone(),
                subscription: self.subscription.clone(),
            }
        }
    }
    const A: MessageAddress<Revoke> = MessageAddress::new("revoke");
    let subscription = call_on_context(&vertx, |ctx| {
        ctx.event_bus().consumer(&A)?.register(|_| Ok(()))
    })
    .await
    .unwrap();
    let message = Revoke {
        vertx: vertx.clone(),
        subscription: subscription.clone(),
    };
    let bus = vertx.event_bus();
    let report = if prebound {
        bus.sender(&A).publish(message)
    } else {
        bus.publish(&A, message)
    }
    .unwrap();
    assert_eq!(
        report,
        PublishReport {
            enqueued: 0,
            dropped: 1
        }
    );
    subscription.wait_closed().await.unwrap();
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!(
        snapshot.active_consumers + snapshot.reserved_slots + snapshot.queued_messages,
        0
    );
    vertx.close().await.unwrap();
}
