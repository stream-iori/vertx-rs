use crate::support::{call_on_context, observe, observe_on_instance, runtime, start_local};
use rstest::rstest;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Notify, Semaphore, mpsc, oneshot};
use vertx_rs::diagnostics::DiagnosticsOptions;
use vertx_rs::eventbus::{ConsumerOptions, DeliveryOptions, MessageAddress, RequestAddress};
use vertx_rs::{VertxError, VertxRuntime};

#[tokio::test]
async fn typed_send_waits_for_capacity_and_drop_releases_the_waiter() {
    struct Reading(u32);
    const ADDRESS: MessageAddress<Reading> = MessageAddress::new("typed-reading");
    const OTHER_TYPE: MessageAddress<u32> = MessageAddress::new("typed-reading");
    const REQUEST: RequestAddress<Reading, u32> = RequestAddress::new("typed-reading");
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(DiagnosticsOptions::default().with_queue_details(true))
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let event_bus = vertx.event_bus();
    let gate = Arc::new(Semaphore::new(0));
    let (task, mut observed) = observe_on_instance(
        vertx,
        &ADDRESS,
        ConsumerOptions::new()
            .with_queue_capacity(1)
            .with_max_concurrency(1),
        Some(gate.clone()),
    )
    .await;
    event_bus.send(&ADDRESS, Reading(0)).await.unwrap();
    assert_eq!(observed.recv().await.unwrap().into_body().0, 0);
    call_on_context(vertx, |ctx| {
        assert!(
            matches!(ctx.vertx().event_bus().on_message(&OTHER_TYPE, |_| Ok(())), Err(VertxError::TypeMismatch(address)) if address == ADDRESS.address())
        );
        assert!(
            matches!(ctx.vertx().event_bus().on_request(&REQUEST, |_| Ok(())), Err(VertxError::TypeMismatch(address)) if address == ADDRESS.address())
        );
        Ok(())
    }).await.unwrap();
    assert!(matches!(
        event_bus.send(&OTHER_TYPE, 0).await,
        Err(VertxError::TypeMismatch(_))
    ));
    event_bus.send(&ADDRESS, Reading(1)).await.unwrap();

    {
        let mut cancelled = std::pin::pin!(event_bus.send(&ADDRESS, Reading(2)));
        assert!(futures::poll!(cancelled.as_mut()).is_pending());
        assert!(futures::poll!(cancelled.as_mut()).is_pending());
        let snapshot = vertx.diagnostics_snapshot();
        assert_eq!(
            (
                snapshot.queued_messages,
                snapshot.reserved_slots,
                snapshot.waiting_senders,
                snapshot.queue_full_events,
            ),
            (1, 0, 1, 1),
        );
        assert_eq!(snapshot.queues[0].capacity, 1);
    }
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!((snapshot.waiting_senders, snapshot.reserved_slots), (0, 0));

    let pending = event_bus.send_with_options(
        &ADDRESS,
        Reading(3),
        DeliveryOptions::new().with_header("path", "send_with_options"),
    );
    tokio::pin!(pending);
    assert!(futures::poll!(&mut pending).is_pending());
    gate.add_permits(1);
    assert_eq!(observed.recv().await.unwrap().into_body().0, 1);
    pending.await.unwrap();
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!((snapshot.waiting_senders, snapshot.queued_messages), (0, 1));
    gate.add_permits(1);
    let delivered = observed.recv().await.unwrap();
    assert_eq!(delivered.body().0, 3);
    assert_eq!(delivered.headers().get("path"), Some("send_with_options"));
    assert_eq!(vertx.diagnostics_snapshot().queued_messages, 0);

    gate.add_permits(1);
    task.unsubscribe().await.unwrap();
    assert!(vertx.diagnostics_snapshot().queues.is_empty());
    let _replacement = observe_on_instance(vertx, &OTHER_TYPE, Default::default(), None).await;
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn send_to_the_current_subscription_requires_an_available_slot(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const ADDRESS: MessageAddress<u32> = MessageAddress::new("self-send");
    const CHECK_FULL: u32 = 0;
    const CHECK_AVAILABLE: u32 = 1;
    const REJECTED: u32 = 2;
    const FOLLOW_UP: u32 = 3;

    let event_bus = vertx.event_bus();
    let started = Arc::new(Notify::new());
    let check_full = Arc::new(Notify::new());
    let (report_full, mut full_result) = mpsc::channel(1);
    let (report_message, mut messages) = mpsc::unbounded_channel();
    let _subscription = call_on_context(vertx, {
        let started = started.clone();
        let check_full = check_full.clone();
        move |ctx| {
            let event_bus = ctx.vertx().event_bus();
            let handle = ctx.vertx().clone();
            ctx.vertx()
                .event_bus()
                .consumer(&ADDRESS)?
                .queue_capacity(1)
                .max_concurrency(1)
                .register(move |message| {
                    let (vertx, event_bus) = (handle.clone(), event_bus.clone());
                    let (started, check_full) = (started.clone(), check_full.clone());
                    let (report_full, report_message) =
                        (report_full.clone(), report_message.clone());
                    async move {
                        if *message.body() == CHECK_FULL {
                            started.notify_one();
                            check_full.notified().await;
                            assert!(matches!(
                                event_bus.sender(&ADDRESS).reserve().await,
                                Err(VertxError::WouldDeadlock)
                            ));
                            let result = event_bus.send(&ADDRESS, REJECTED).await;
                            report_full
                                .try_send((result, vertx.diagnostics_snapshot()))
                                .unwrap();
                            return Ok(());
                        }
                        if *message.body() == CHECK_AVAILABLE {
                            let options = DeliveryOptions::new().with_header("path", "self-send");
                            event_bus
                                .send_with_options(&ADDRESS, FOLLOW_UP, options)
                                .await?;
                        }
                        report_message.send(message).unwrap();
                        Ok(())
                    }
                })
        }
    })
    .await
    .unwrap();

    event_bus.send(&ADDRESS, CHECK_FULL).await.unwrap();
    let deadline = Duration::from_secs(2);
    tokio::time::timeout(deadline, started.notified())
        .await
        .unwrap();
    event_bus.send(&ADDRESS, CHECK_AVAILABLE).await.unwrap();
    check_full.notify_one();

    let (result, snapshot) = tokio::time::timeout(deadline, full_result.recv())
        .await
        .expect("sending to the current full subscription should return immediately")
        .unwrap();
    assert!(matches!(result, Err(VertxError::WouldDeadlock)));
    assert_eq!(snapshot.waiting_senders, 0);
    assert_eq!(snapshot.reserved_slots, 0);
    assert_eq!(snapshot.queue_full_events, 2);
    assert_eq!(snapshot.queued_messages, 1);

    let next = tokio::time::timeout(deadline, messages.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(*next.body(), CHECK_AVAILABLE);
    let follow_up = tokio::time::timeout(deadline, messages.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(*follow_up.body(), FOLLOW_UP);
    assert_eq!(follow_up.headers().get("path"), Some("self-send"));
    runtime.close().await.unwrap();
    assert!(messages.recv().await.is_none());
}

#[rstest]
#[tokio::test]
async fn send_can_wait_for_another_subscription_in_the_same_context(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const TARGET: MessageAddress<u32> = MessageAddress::new("target");
    const FORWARD: MessageAddress<u32> = MessageAddress::new("forward");

    let gate = Arc::new(Semaphore::new(0));
    let waiting = Arc::new(Notify::new());
    let (report, mut forwarded) = mpsc::channel(1);
    let ((_target, mut received), _forwarder) = call_on_context(vertx, {
        let gate = gate.clone();
        let waiting = waiting.clone();
        move |ctx| {
            // Both subscriptions inherit this call's Context and run in separate tasks.
            let event_bus = ctx.vertx().event_bus();
            let consumer = ctx
                .vertx()
                .event_bus()
                .consumer(&TARGET)?
                .queue_capacity(1)
                .max_concurrency(1);
            let target = observe(consumer, Some(gate))?;
            let forwarder = ctx
                .vertx()
                .event_bus()
                .on_message(&FORWARD, move |message| {
                    let (event_bus, waiting, report) =
                        (event_bus.clone(), waiting.clone(), report.clone());
                    async move {
                        let mut send = std::pin::pin!(event_bus.send(&TARGET, message.into_body()));
                        assert!(futures::poll!(send.as_mut()).is_pending());
                        waiting.notify_one();
                        report.try_send(send.await).unwrap();
                        Ok(())
                    }
                })?;
            Ok((target, forwarder))
        }
    })
    .await
    .unwrap();

    let event_bus = vertx.event_bus();
    event_bus.send(&TARGET, 0).await.unwrap();
    assert_eq!(received.recv().await.unwrap().into_body(), 0);
    event_bus.send(&TARGET, 1).await.unwrap();
    event_bus.send(&FORWARD, 2).await.unwrap();
    let deadline = Duration::from_secs(2);
    tokio::time::timeout(deadline, waiting.notified())
        .await
        .unwrap();
    assert_eq!(vertx.diagnostics_snapshot().waiting_senders, 1);

    gate.add_permits(1);
    assert_eq!(received.recv().await.unwrap().into_body(), 1);
    tokio::time::timeout(deadline, forwarded.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(vertx.diagnostics_snapshot().waiting_senders, 0);
    gate.add_permits(2);
    assert_eq!(received.recv().await.unwrap().into_body(), 2);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn deployment_stop_releases_a_send_waiting_for_capacity(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const FULL: MessageAddress<u32> = MessageAddress::new("deployment-full");
    let event_bus = vertx.event_bus();
    let gate = Arc::new(Semaphore::new(0));
    let handler_gate = gate.clone();
    let (deployment, (handler, mut observed)) = start_local(vertx, move |ctx| async move {
        let consumer = ctx
            .vertx()
            .event_bus()
            .consumer(&FULL)?
            .queue_capacity(1)
            .max_concurrency(1);
        observe(consumer, Some(handler_gate))
    })
    .await;
    event_bus.send(&FULL, 0).await.unwrap();
    assert_eq!(observed.recv().await.unwrap().into_body(), 0);
    event_bus.send(&FULL, 1).await.unwrap();

    let mut sending = std::pin::pin!(event_bus.send(&FULL, 2));
    assert!(futures::poll!(sending.as_mut()).is_pending());
    deployment.begin_stop();
    let stopped = deployment.wait_stopped();
    gate.add_permits(1);
    stopped.await.unwrap();

    assert!(
        matches!(sending.await, Err(VertxError::ChannelClosed(address)) if address == FULL.address())
    );
    assert!(
        matches!(handler.wait_closed().await, Err(VertxError::DeploymentUnavailable(id)) if id == deployment.id())
    );
    assert!(matches!(
        event_bus.send(&FULL, 3).await,
        Err(VertxError::NoConsumer(_))
    ));
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!((snapshot.waiting_senders, snapshot.reserved_slots), (0, 0));
    assert!(observed.recv().await.is_none());
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn closing_unblocks_a_send_waiting_for_capacity(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const FULL: MessageAddress<()> = MessageAddress::new("full");
    let event_bus = vertx.event_bus();
    let (_task, mut observed) = observe_on_instance(
        vertx,
        &FULL,
        ConsumerOptions::new()
            .with_queue_capacity(1)
            .with_max_concurrency(1),
        Some(Arc::new(Semaphore::new(0))),
    )
    .await;
    event_bus.send(&FULL, ()).await.unwrap();
    observed.recv().await.unwrap();
    event_bus.send(&FULL, ()).await.unwrap();

    let (waiting, started) = oneshot::channel();
    let sender = tokio::spawn(async move {
        let mut sending = std::pin::pin!(event_bus.send(&FULL, ()));
        assert!(futures::poll!(sending.as_mut()).is_pending());
        waiting.send(()).unwrap();
        sending.await
    });
    started.await.unwrap();
    runtime.close().await.unwrap();
    assert!(matches!(
        sender.await.unwrap(),
        Err(VertxError::VertxClosed)
    ));
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!((snapshot.waiting_senders, snapshot.reserved_slots), (0, 0));
}

#[rstest]
#[tokio::test]
async fn permits_release_capacity_and_never_follow_a_rebound_route(runtime: VertxRuntime) {
    const IN: MessageAddress<u32> = MessageAddress::new("permit");
    let vertx = runtime.vertx();
    let bus = vertx.event_bus();
    let mailbox = |ctx: vertx_rs::EventLoopContext| async move {
        Ok((
            ctx.vertx().event_bus().subscribe_with_capacity(&IN, 1)?,
            ctx.handle(),
        ))
    };
    let (first, _inbox) = start_local(vertx, mailbox).await;
    let sender = bus.sender(&IN);
    let slot = sender.reserve().await.unwrap();
    assert_eq!(vertx.diagnostics_snapshot().reserved_slots, 1);
    assert!(matches!(
        sender.try_send(1),
        Err(vertx_rs::eventbus::TrySendError::Full(1))
    ));
    {
        let mut waiting = std::pin::pin!(sender.reserve());
        assert!(futures::poll!(&mut waiting).is_pending());
        assert_eq!(vertx.diagnostics_snapshot().waiting_senders, 1);
    }
    assert_eq!(vertx.diagnostics_snapshot().waiting_senders, 0);
    drop(slot);
    assert_eq!(vertx.diagnostics_snapshot().reserved_slots, 0);
    let old = sender.reserve().await.unwrap();
    let mut waiting = std::pin::pin!(sender.reserve());
    assert!(futures::poll!(&mut waiting).is_pending());
    tokio::time::timeout(Duration::from_secs(2), first.stop())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(waiting.await, Err(VertxError::ChannelClosed(_))));

    let (_, (mut inbox, owner)) = start_local(vertx, mailbox).await;
    assert!(matches!(old.send(2), Err(VertxError::ChannelClosed(_))));
    let slot = sender.reserve().await.unwrap();
    slot.send_with_options(3, DeliveryOptions::new().with_header("id", "abc"))
        .unwrap();
    assert_eq!(vertx.diagnostics_snapshot().reserved_slots, 0);
    owner
        .spawn(async move {
            let message = inbox.recv().await.unwrap().unwrap();
            assert_eq!(message.headers().get("id"), Some("abc"));
            assert_eq!(message.into_body(), 3);
        })
        .unwrap()
        .await
        .unwrap();

    let (_, _inbox) = start_local(vertx, mailbox).await;
    let slot = sender.reserve().await.unwrap();
    runtime.close().await.unwrap();
    assert!(matches!(slot.send(4), Err(VertxError::VertxClosed)));
}
