//! Typed routing, delivery, request/reply and bounded queue admission.

use super::support::{
    call_on_context, echo, local, observe, observe_on_instance, runtime, start_local,
};
use rstest::rstest;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{Notify, Semaphore, mpsc, oneshot};
use vertx_rs::{
    VertxError, VertxRuntime,
    diagnostics::DiagnosticsOptions,
    diagnostics::ExecutionInfo,
    eventbus::MessageAddress,
    eventbus::RequestAddress,
    eventbus::{Consumer, ConsumerOptions, DeliveryOptions, Envelope, PublishReport, Subscription},
};

#[tokio::test]
async fn typed_send_waits_for_capacity_and_drop_releases_the_waiter() {
    struct Reading(u32);
    const ADDRESS: MessageAddress<Reading> = MessageAddress::new("typed-reading");
    const OTHER_TYPE: MessageAddress<u32> = MessageAddress::new("typed-reading");
    const REQUEST: RequestAddress<Reading, u32> = RequestAddress::new("typed-reading");
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(DiagnosticsOptions {
            queue_details: true,
            ..Default::default()
        })
        .build()
        .unwrap();
    let vx = runtime.vertx();
    let bus = vx.event_bus();
    let gate = Arc::new(Semaphore::new(0));
    let (task, mut observed) = observe_on_instance(
        vx,
        &ADDRESS,
        ConsumerOptions::new()
            .with_capacity(1)
            .with_max_in_flight(1),
        Some(gate.clone()),
    )
    .await;
    bus.send(&ADDRESS, Reading(0)).await.unwrap();
    assert_eq!(observed.recv().await.unwrap().into_body().0, 0);
    call_on_context(vx, |vertx| {
        assert!(
            matches!(vertx.consumer(&OTHER_TYPE)?.handler(|_| Ok(())), Err(VertxError::TypeMismatch(address)) if address == ADDRESS.address())
        );
        assert!(
            matches!(vertx.request_consumer(&REQUEST)?.handler(|_| Ok(())), Err(VertxError::TypeMismatch(address)) if address == ADDRESS.address())
        );
        Ok(())
    }).await.unwrap();
    assert!(matches!(
        bus.send(&OTHER_TYPE, 0).await,
        Err(VertxError::TypeMismatch(_))
    ));
    bus.send(&ADDRESS, Reading(1)).await.unwrap();

    {
        let mut cancelled = std::pin::pin!(bus.send(&ADDRESS, Reading(2)));
        assert!(futures::poll!(cancelled.as_mut()).is_pending());
        assert!(futures::poll!(cancelled.as_mut()).is_pending());
        let snapshot = vx.diagnostics();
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
    let snapshot = vx.diagnostics();
    assert_eq!((snapshot.waiting_senders, snapshot.reserved_slots), (0, 0));

    let pending = bus.send_with(
        &ADDRESS,
        Reading(3),
        DeliveryOptions::new().header("path", "send_with"),
    );
    tokio::pin!(pending);
    assert!(futures::poll!(&mut pending).is_pending());
    gate.add_permits(1);
    assert_eq!(observed.recv().await.unwrap().into_body().0, 1);
    pending.await.unwrap();
    let snapshot = vx.diagnostics();
    assert_eq!((snapshot.waiting_senders, snapshot.queued_messages), (0, 1));
    gate.add_permits(1);
    let delivered = observed.recv().await.unwrap();
    assert_eq!(delivered.body().0, 3);
    assert_eq!(delivered.headers().get("path"), Some("send_with"));
    assert_eq!(vx.diagnostics().queued_messages, 0);

    gate.add_permits(1);
    task.unregister().await.unwrap();
    assert!(vx.diagnostics().queues.is_empty());
    let _replacement = observe_on_instance(vx, &OTHER_TYPE, Default::default(), None).await;
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn send_to_the_current_subscription_requires_an_available_slot(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const ADDRESS: MessageAddress<u32> = MessageAddress::new("self-send");
    const CHECK_FULL: u32 = 0;
    const CHECK_AVAILABLE: u32 = 1;
    const REJECTED: u32 = 2;
    const FOLLOW_UP: u32 = 3;

    let bus = vx.event_bus();
    let started = Arc::new(Notify::new());
    let check_full = Arc::new(Notify::new());
    let (report_full, mut full_result) = mpsc::channel(1);
    let (report_message, mut messages) = mpsc::unbounded_channel();
    let _subscription = call_on_context(vx, {
        let started = started.clone();
        let check_full = check_full.clone();
        move |vertx| {
            let bus = vertx.event_bus();
            vertx
                .consumer_with(
                    &ADDRESS,
                    ConsumerOptions::new()
                        .with_capacity(1)
                        .with_max_in_flight(1),
                )?
                .handler(move |message| {
                    let (vertx, bus) = (vertx.vertx().clone(), bus.clone());
                    let (started, check_full) = (started.clone(), check_full.clone());
                    let (report_full, report_message) =
                        (report_full.clone(), report_message.clone());
                    async move {
                        if *message.body() == CHECK_FULL {
                            started.notify_one();
                            check_full.notified().await;
                            let result = bus.send(&ADDRESS, REJECTED).await;
                            report_full.try_send((result, vertx.diagnostics())).unwrap();
                            return Ok(());
                        }
                        if *message.body() == CHECK_AVAILABLE {
                            let options = DeliveryOptions::new().header("path", "self-send");
                            bus.send_with(&ADDRESS, FOLLOW_UP, options).await?;
                        }
                        report_message.send(message).unwrap();
                        Ok(())
                    }
                })
        }
    })
    .await
    .unwrap();

    bus.send(&ADDRESS, CHECK_FULL).await.unwrap();
    let deadline = Duration::from_secs(2);
    tokio::time::timeout(deadline, started.notified())
        .await
        .unwrap();
    bus.send(&ADDRESS, CHECK_AVAILABLE).await.unwrap();
    check_full.notify_one();

    let (result, snapshot) = tokio::time::timeout(deadline, full_result.recv())
        .await
        .expect("sending to the current full subscription should return immediately")
        .unwrap();
    assert!(matches!(result, Err(VertxError::WouldDeadlock)));
    assert_eq!(snapshot.waiting_senders, 0);
    assert_eq!(snapshot.reserved_slots, 0);
    assert_eq!(snapshot.queue_full_events, 1);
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
    let vx = runtime.vertx();
    const TARGET: MessageAddress<u32> = MessageAddress::new("target");
    const FORWARD: MessageAddress<u32> = MessageAddress::new("forward");

    let gate = Arc::new(Semaphore::new(0));
    let waiting = Arc::new(Notify::new());
    let (report, mut forwarded) = mpsc::channel(1);
    let ((_target, mut received), _forwarder) = call_on_context(vx, {
        let gate = gate.clone();
        let waiting = waiting.clone();
        move |vertx| {
            // Both subscriptions inherit this call's Context and run in separate tasks.
            let bus = vertx.event_bus();
            let consumer = vertx.consumer_with(
                &TARGET,
                ConsumerOptions::new()
                    .with_capacity(1)
                    .with_max_in_flight(1),
            )?;
            let target = observe(consumer, Some(gate))?;
            let forwarder = vertx.consumer(&FORWARD)?.handler(move |message| {
                let (bus, waiting, report) = (bus.clone(), waiting.clone(), report.clone());
                async move {
                    let mut send = std::pin::pin!(bus.send(&TARGET, message.into_body()));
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

    let bus = vx.event_bus();
    bus.send(&TARGET, 0).await.unwrap();
    assert_eq!(received.recv().await.unwrap().into_body(), 0);
    bus.send(&TARGET, 1).await.unwrap();
    bus.send(&FORWARD, 2).await.unwrap();
    let deadline = Duration::from_secs(2);
    tokio::time::timeout(deadline, waiting.notified())
        .await
        .unwrap();
    assert_eq!(vx.diagnostics().waiting_senders, 1);

    gate.add_permits(1);
    assert_eq!(received.recv().await.unwrap().into_body(), 1);
    tokio::time::timeout(deadline, forwarded.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(vx.diagnostics().waiting_senders, 0);
    gate.add_permits(2);
    assert_eq!(received.recv().await.unwrap().into_body(), 2);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn message_consumer_owns_its_runtime_address(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    let bus = vx.event_bus();
    let (_task, mut observed) = call_on_context(vx, |vertx| {
        let consumer = {
            let name = String::from("reading.runtime");
            let address = MessageAddress::<u32>::new(&name);
            vertx.consumer(&address).unwrap()
        };
        let name = String::from("reading.runtime");
        assert_eq!(consumer.address(), name);
        observe(consumer, None)
    })
    .await
    .unwrap();
    let name = String::from("reading.runtime");
    let address = MessageAddress::new(&name);
    let report = bus.publish(&address, 1u32).unwrap();
    assert_eq!(report.enqueued, 1);
    assert_eq!(report.dropped, 0);
    assert_eq!(observed.recv().await.unwrap().into_body(), 1);
    bus.send(&address, 2).await.unwrap();
    assert_eq!(observed.recv().await.unwrap().into_body(), 2);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn broadcast_and_round_robin_use_the_same_subscribers(runtime: VertxRuntime) {
    let vx = runtime.vertx();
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
    let bus = vx.event_bus();
    let gate = Arc::new(Semaphore::new(0));
    let (_full, mut full) = observe_on_instance(
        vx,
        &ADDRESS,
        ConsumerOptions::new()
            .with_capacity(1)
            .with_max_in_flight(1),
        Some(gate.clone()),
    )
    .await;
    let clones = Arc::new(AtomicUsize::new(0));
    bus.publish(
        &ADDRESS,
        Reading {
            value: 0,
            clones: clones.clone(),
        },
    )
    .unwrap();
    assert_eq!(full.recv().await.unwrap().body().value, 0);
    clones.store(0, Ordering::SeqCst);
    let (_ready, mut ready) = observe_on_instance(vx, &ADDRESS, Default::default(), None).await;
    let reading = |value| Reading {
        value,
        clones: clones.clone(),
    };
    assert_eq!(
        bus.publish_with(
            &ADDRESS,
            reading(1),
            DeliveryOptions::new()
                .header("x", "1")
                .header("y", "2")
                .header("x", "3"),
        )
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
    let report = bus
        .publish_with(
            &ADDRESS,
            reading(2),
            DeliveryOptions::new().header("path", "publish"),
        )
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
    assert_eq!(vx.diagnostics().broadcast_dropped, 1);

    // Repeated polls keep waiting on the first consumer's full mailbox.
    let mut sending = std::pin::pin!(bus.send(&ADDRESS, reading(3)));
    assert!(futures::poll!(sending.as_mut()).is_pending());
    assert!(futures::poll!(sending.as_mut()).is_pending());
    assert_eq!(vx.diagnostics().waiting_senders, 1);
    bus.send(&ADDRESS, reading(4)).await.unwrap();
    assert_eq!(ready.recv().await.unwrap().body().value, 4);

    gate.add_permits(1);
    let second = full.recv().await.unwrap();
    assert_eq!(second.body().value, 1);
    assert!(second.headers().iter().eq(expected));
    sending.await.unwrap();
    gate.add_permits(1);
    assert_eq!(full.recv().await.unwrap().body().value, 3);
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn publish_reports_admission_with_diagnostics_disabled() {
    const BROADCAST: MessageAddress<u32> = MessageAddress::new("broadcast");
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(DiagnosticsOptions {
            enabled: false,
            ..DiagnosticsOptions::default()
        })
        .build()
        .unwrap();
    let vx = runtime.vertx();
    let bus = vx.event_bus();
    assert_eq!(
        bus.publish(&BROADCAST, 1).unwrap(),
        PublishReport::default()
    );
    let (enqueued, dropped, mut observed) = call_on_context(vx, |vertx| {
        let bus = vertx.event_bus();
        let (_task, observed) = observe(
            vertx.consumer_with(
                &BROADCAST,
                ConsumerOptions::new()
                    .with_capacity(1)
                    .with_max_in_flight(1),
            )?,
            None,
        )?;
        // Synchronous sends in the registration poll happen before the handler runs.
        Ok((
            bus.publish(&BROADCAST, 1)?,
            bus.publish(&BROADCAST, 2)?,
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
    assert_eq!(vx.diagnostics().broadcast_dropped, 0);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn verticles_communicate_through_their_bound_buses(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const UPSTREAM: RequestAddress<String, String> = RequestAddress::new("upstream");
    const CALLER: RequestAddress<String, String> = RequestAddress::new("caller");
    echo(vx, &UPSTREAM).await;
    vx.deploy(local(|vertx| async move {
        let bus = vertx.event_bus();
        vertx.request_consumer(&CALLER)?.handler(move |env| {
            let bus = bus.clone();
            async move {
                let response = bus.request(&UPSTREAM, env.body().clone()).await?;
                env.reply(response)
            }
        })?;
        Ok(())
    }))
    .await
    .unwrap();
    assert_eq!(
        vx.event_bus()
            .request(&CALLER, "hello".to_owned())
            .await
            .unwrap(),
        "hello"
    );
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn registration_in_stopping_deployment_is_rejected(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const LATE: MessageAddress<()> = MessageAddress::new("late");
    struct LateConsumer(Option<Consumer<Envelope<()>>>);
    impl vertx_rs::Verticle for LateConsumer {
        async fn start(&mut self, vertx: &vertx_rs::LocalContext) -> vertx_rs::Result<()> {
            self.0 = Some(vertx.consumer(&LATE)?);
            Ok(())
        }
        async fn stop(&mut self, vertx: &vertx_rs::StopContext) -> vertx_rs::Result<()> {
            assert!(vertx_rs::LocalContext::try_current().is_err());

            assert!(matches!(
                            self.0.take().unwrap().handler(|_| Ok(())),
            Err(VertxError::DeploymentTerminated(id)) if id==vertx.deployment_id()
                        ));
            Ok(())
        }
    }
    let deployment = vx.deploy(LateConsumer(None)).await.unwrap();
    deployment.stop().await.unwrap();
    assert_eq!(vx.diagnostics().active_consumers, 0);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn undeploy_removes_only_its_own_subscribers(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const SHARED: MessageAddress<u32> = MessageAddress::new("shared");
    let register =
        |vertx: vertx_rs::LocalContext| async move { observe(vertx.consumer(&SHARED)?, None) };
    let (first, (removed, _)) = super::support::start_local(vx, register).await;
    let (_second, (_retained, mut retained)) = super::support::start_local(vx, register).await;
    let bus = vx.event_bus();
    let (_instance, mut instance) =
        observe_on_instance(vx, &SHARED, Default::default(), None).await;

    first.stop().await.unwrap();

    assert_eq!(vx.diagnostics().active_consumers, 2);
    bus.publish(&SHARED, 42).unwrap();
    assert_eq!(retained.recv().await.unwrap().into_body(), 42);
    assert_eq!(instance.recv().await.unwrap().into_body(), 42);
    assert!(matches!(
        removed.closed().await,
        Err(VertxError::DeploymentTerminated(id)) if id == first.id()
    ));
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn instance_bus_only_binds_to_contexts_in_the_same_instance(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const OWNED: MessageAddress<u32> = MessageAddress::new("owned");
    const FOREIGN: MessageAddress<u32> = MessageAddress::new("foreign");
    let other_runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let other = other_runtime.vertx().clone();
    let candidate = call_on_context(&other, |ctx| ctx.consumer(&FOREIGN))
        .await
        .unwrap();

    let id = vx
        .deploy(local(move |vertx| async move {
            assert!(matches!(
                candidate.handler(|_| Ok(())),
                Err(VertxError::ContextMismatch)
            ));
            vertx.consumer(&OWNED)?.handler(|_| Ok(()))?;
            Ok(())
        }))
        .await
        .unwrap();
    assert!(matches!(
        other.event_bus().send(&FOREIGN, 42).await,
        Err(VertxError::NoConsumer(_))
    ));
    let (_handler, mut observed) =
        observe_on_instance(&other, &FOREIGN, Default::default(), None).await;
    id.stop().await.unwrap();
    assert!(matches!(
        vx.event_bus().send(&OWNED, 42).await,
        Err(VertxError::NoConsumer(_))
    ));
    other.event_bus().send(&FOREIGN, 42).await.unwrap();
    assert_eq!(observed.recv().await.unwrap().into_body(), 42);

    other_runtime.close().await.unwrap();
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn a_consumer_is_routable_only_after_its_handler_starts(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const DROP: MessageAddress<()> = MessageAddress::new("drop");
    let bus = vx.event_bus();
    let consumer = call_on_context(vx, |ctx| ctx.consumer(&DROP))
        .await
        .unwrap();
    assert_eq!(vx.diagnostics().active_consumers, 0);
    assert!(matches!(
        bus.send(&DROP, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    assert_eq!(bus.publish(&DROP, ()).unwrap(), PublishReport::default());
    assert!(matches!(
        consumer.handler(|_| Ok(())),
        Err(VertxError::ContextMismatch)
    ));
    assert_eq!(vx.diagnostics().active_consumers, 0);
    let (task, mut observed) = observe_on_instance(vx, &DROP, Default::default(), None).await;
    bus.send(&DROP, ()).await.unwrap();
    observed.recv().await.unwrap();
    task.unregister().await.unwrap();
    assert_eq!(vx.diagnostics().active_consumers, 0);
    assert!(matches!(
        bus.send(&DROP, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn local_callback_can_start_its_own_unregister(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const SELF: MessageAddress<()> = MessageAddress::new("self-unregister");
    let (own, handle) = oneshot::channel::<Subscription>();
    let (finished, mut dropped) = oneshot::channel();
    let (subscription, same_context_waiter) = call_on_context(vx, move |vertx| {
        let execution = ExecutionInfo::current().unwrap();
        let thread = std::thread::current().id();
        let local = Rc::new(());
        let on_drop = std::mem::DropGuard::new(local, move |_| {
            assert_eq!(ExecutionInfo::current(), Some(execution));
            assert_eq!(std::thread::current().id(), thread);
            finished.send(()).unwrap();
        });
        let mut pending = Some((handle, on_drop));
        let subscription = vertx.consumer(&SELF)?.handler(move |_| {
            let (handle, on_drop) = pending.take().expect("exactly one callback");
            async move {
                let _on_drop = on_drop;
                let subscription = handle.await.unwrap();
                assert!(matches!(
                    subscription.unregister().await,
                    Err(VertxError::WouldDeadlock)
                ));
                subscription.request_unregister();
                Ok(())
            }
        })?;
        let waiter = vertx.spawn(subscription.closed())?;
        Ok((subscription, waiter))
    })
    .await
    .unwrap();
    assert!(own.send(subscription.clone()).is_ok());
    let bus = vx.event_bus();
    bus.send(&SELF, ()).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), same_context_waiter)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    subscription.closed().await.unwrap();
    dropped.try_recv().unwrap();
    assert!(matches!(
        bus.send(&SELF, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn message_passing_between_consumer_tasks(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");
    const FORWARD: RequestAddress<u32, u32> = RequestAddress::new("forward");
    vx.deploy(local(|vertx| async move {
        let bus = vertx.event_bus();
        vertx.request_consumer(&DOUBLE)?.handler(|env| {
            let n = *env.body() * 2;
            env.reply(n)
        })?;
        vertx.request_consumer(&FORWARD)?.handler(move |env| {
            let bus = bus.clone();
            async move {
                let n = bus.request(&DOUBLE, *env.body()).await?;
                env.reply(n)
            }
        })?;
        Ok(())
    }))
    .await
    .unwrap();
    assert_eq!(vx.event_bus().request(&FORWARD, 21).await.unwrap(), 42);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn deployment_stop_releases_a_send_waiting_for_capacity(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const FULL: MessageAddress<u32> = MessageAddress::new("deployment-full");
    let bus = vx.event_bus();
    let gate = Arc::new(Semaphore::new(0));
    let handler_gate = gate.clone();
    let (deployment, (handler, mut observed)) = start_local(vx, move |vertx| async move {
        let consumer = vertx.consumer_with(
            &FULL,
            ConsumerOptions::new()
                .with_capacity(1)
                .with_max_in_flight(1),
        )?;
        observe(consumer, Some(handler_gate))
    })
    .await;
    bus.send(&FULL, 0).await.unwrap();
    assert_eq!(observed.recv().await.unwrap().into_body(), 0);
    bus.send(&FULL, 1).await.unwrap();

    let mut sending = std::pin::pin!(bus.send(&FULL, 2));
    assert!(futures::poll!(sending.as_mut()).is_pending());
    deployment.request_stop();
    let stopped = deployment.stopped();
    gate.add_permits(1);
    stopped.await.unwrap();

    assert!(
        matches!(sending.await, Err(VertxError::ChannelClosed(address)) if address == FULL.address())
    );
    assert!(
        matches!(handler.closed().await, Err(VertxError::DeploymentTerminated(id)) if id == deployment.id())
    );
    assert!(matches!(
        bus.send(&FULL, 3).await,
        Err(VertxError::NoConsumer(_))
    ));
    let snapshot = vx.diagnostics();
    assert_eq!((snapshot.waiting_senders, snapshot.reserved_slots), (0, 0));
    assert!(observed.recv().await.is_none());
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn closing_unblocks_a_send_waiting_for_capacity(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const FULL: MessageAddress<()> = MessageAddress::new("full");
    let bus = vx.event_bus();
    let (_task, mut observed) = observe_on_instance(
        vx,
        &FULL,
        ConsumerOptions::new()
            .with_capacity(1)
            .with_max_in_flight(1),
        Some(Arc::new(Semaphore::new(0))),
    )
    .await;
    bus.send(&FULL, ()).await.unwrap();
    observed.recv().await.unwrap();
    bus.send(&FULL, ()).await.unwrap();

    let (waiting, started) = oneshot::channel();
    let sender = tokio::spawn(async move {
        let mut sending = std::pin::pin!(bus.send(&FULL, ()));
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
    let snapshot = vx.diagnostics();
    assert_eq!((snapshot.waiting_senders, snapshot.reserved_slots), (0, 0));
}

#[rstest]
#[tokio::test]
async fn send_supports_non_unpin_messages_and_close_discards_queued_messages(
    runtime: VertxRuntime,
) {
    let vx = runtime.vertx();
    struct PinnedMessage {
        value: u32,
        _pin: std::marker::PhantomPinned,
    }
    const PINNED: MessageAddress<PinnedMessage> = MessageAddress::new("pinned");
    let bus = vx.event_bus();
    let (sent, mut seen) = mpsc::unbounded_channel();
    let handler = call_on_context(vx, move |vertx| {
        let mut stopping = Some(vertx.stopping());
        vertx
            .consumer_with(&PINNED, ConsumerOptions::new().with_max_in_flight(1))?
            .handler(move |envelope| {
                sent.send(envelope.body().value).unwrap();
                let stopping = stopping.take();
                async move {
                    if let Some(stopping) = stopping {
                        stopping.await;
                    }
                    Ok(())
                }
            })
    })
    .await
    .unwrap();
    bus.send(
        &PINNED,
        PinnedMessage {
            value: 42,
            _pin: std::marker::PhantomPinned,
        },
    )
    .await
    .unwrap();
    assert_eq!(seen.recv().await.unwrap(), 42);
    bus.send(
        &PINNED,
        PinnedMessage {
            value: 43,
            _pin: std::marker::PhantomPinned,
        },
    )
    .await
    .unwrap();
    runtime.close().await.unwrap();
    assert!(matches!(
        handler.closed().await,
        Err(VertxError::VertxClosed)
    ));
    assert!(seen.recv().await.is_none());
}

#[rstest]
#[tokio::test]
async fn serial_handler_keeps_the_same_future_across_wakes(runtime: VertxRuntime) {
    use std::task::Poll;

    struct Guard(Arc<AtomicUsize>);
    impl Drop for Guard {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    const WORK: RequestAddress<usize, usize> = RequestAddress::new("wake-in-handler");
    let drops = Arc::new(AtomicUsize::new(0));
    let observed = drops.clone();
    let vx = runtime.vertx();
    vx.deploy(local(move |ctx| async move {
        ctx.request_consumer(&WORK)?.handler(move |request| {
            let guard = Guard(observed.clone());
            async move {
                let original = std::ptr::from_ref(&guard);
                let mut polls = 0;
                std::future::poll_fn(|cx| {
                    assert!(std::ptr::eq(original, &guard));
                    polls += 1;
                    if polls > *request.body() {
                        return Poll::Ready(());
                    }
                    cx.waker().wake_by_ref();
                    Poll::Pending
                })
                .await;
                request.reply(polls)
            }
        })?;
        Ok(())
    }))
    .await
    .unwrap();
    for pending in [0, 1, 5] {
        assert_eq!(
            vx.event_bus().request(&WORK, pending).await.unwrap(),
            pending + 1
        );
    }
    runtime.close().await.unwrap();
    assert_eq!(drops.load(Ordering::Relaxed), 3);
}

#[rstest]
#[tokio::test]
async fn default_handler_finishes_before_dequeueing_the_next(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const WORK: RequestAddress<u8, u8> = RequestAddress::new("serial-work");
    const CHECK: RequestAddress<(), ()> = RequestAddress::new("in-flight-check");
    let (entered, mut started) = mpsc::unbounded_channel();
    let gate = Arc::new(Semaphore::new(0));
    let handler_gate = gate.clone();
    vx.deploy(local(move |vertx| async move {
        let consumer =
            vertx.request_consumer_with(&WORK, ConsumerOptions::new().with_capacity(1))?;
        let context_id = ExecutionInfo::current().unwrap().context_id;
        let thread = std::thread::current().id();
        consumer.handler(move |request| {
            assert_eq!(ExecutionInfo::current().unwrap().context_id, context_id);
            assert_eq!(std::thread::current().id(), thread);
            let value = *request.body();
            let gate = handler_gate.clone();
            let entered = entered.clone();
            async move {
                entered.send(value).unwrap();
                gate.acquire().await.unwrap().forget();
                assert_eq!(ExecutionInfo::current().unwrap().context_id, context_id);
                assert_eq!(std::thread::current().id(), thread);
                request.reply(value)
            }
        })?;
        vertx.request_consumer(&CHECK)?.handler(move |request| {
            assert_eq!(ExecutionInfo::current().unwrap().context_id, context_id);
            request.reply(())
        })?;
        Ok(())
    }))
    .await
    .unwrap();
    let bus = vx.event_bus();
    let first_bus = bus.clone();
    let first = tokio::spawn(async move { first_bus.request(&WORK, 1).await });
    assert_eq!(started.recv().await.unwrap(), 1);
    let next = bus.request(&WORK, 2);
    tokio::pin!(next);
    assert!(futures::poll!(&mut next).is_pending());
    bus.request(&CHECK, ()).await.unwrap();
    assert_eq!(vx.diagnostics().queued_messages, 1);
    assert!(matches!(
        started.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    gate.add_permits(1);
    assert_eq!(first.await.unwrap().unwrap(), 1);
    assert_eq!(started.recv().await.unwrap(), 2);
    gate.add_permits(1);
    assert_eq!(next.await.unwrap(), 2);
    assert_eq!(vx.diagnostics().queued_messages, 0);
    runtime.close().await.unwrap();
}

#[rstest]
#[case::zero_capacity(ConsumerOptions::new().with_capacity(0))]
#[case::above_semaphore_limit(ConsumerOptions::new().with_capacity(usize::MAX))]
#[case::zero_in_flight_limit(ConsumerOptions::new().with_max_in_flight(0))]
#[tokio::test]
async fn invalid_consumer_options_are_rejected(
    #[case] options: ConsumerOptions,
    runtime: VertxRuntime,
) {
    let vx = runtime.vertx();
    const INVALID: MessageAddress<()> = MessageAddress::new("invalid");
    assert!(matches!(
        call_on_context(vx, move |ctx| ctx.consumer_with(&INVALID, options)).await,
        Err(VertxError::InvalidOptions(_))
    ));
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn publish_skips_only_full_mailboxes(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const ADDRESS: MessageAddress<u32> = MessageAddress::new("bounded-publish");
    let bus = vx.event_bus();
    let (entered, started) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    let (report, mut observed) = mpsc::unbounded_channel();
    call_on_context(vx, move |vertx| {
        let mut signals = Some((entered, gate));
        vertx
            .consumer_with(
                &ADDRESS,
                ConsumerOptions::new()
                    .with_capacity(1)
                    .with_max_in_flight(1),
            )?
            .handler(move |message| {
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

    bus.send(&ADDRESS, 1).await.unwrap();
    started.await.unwrap();
    assert_eq!(bus.publish(&ADDRESS, 2).unwrap().enqueued, 1);
    assert_eq!(bus.publish(&ADDRESS, 99).unwrap().dropped, 1);
    release.send(()).unwrap();
    assert_eq!(observed.recv().await, Some(1));
    assert_eq!(observed.recv().await, Some(2));

    let (_subscription, mut other) =
        observe_on_instance(vx, &ADDRESS, Default::default(), None).await;
    assert_eq!(bus.publish(&ADDRESS, 3).unwrap().enqueued, 2);
    assert_eq!(observed.recv().await, Some(3));
    assert_eq!(other.recv().await.unwrap().into_body(), 3);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn handlers_overlap_until_the_in_flight_limit(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const WORK: RequestAddress<u8, u8> = RequestAddress::new("overlapping-work");
    let (report, mut started) = mpsc::unbounded_channel();
    let (release_first, first_gate) = oneshot::channel();
    let (release_second, second_gate) = oneshot::channel();
    let subscription = call_on_context(vx, move |vertx| {
        let mut first_gate = Some(first_gate);
        let mut second_gate = Some(second_gate);
        vertx
            .request_consumer_with(
                &WORK,
                ConsumerOptions::new()
                    .with_capacity(1)
                    .with_max_in_flight(2),
            )?
            .handler(move |request| {
                let report = report.clone();
                let value = *request.body();
                let gate = match value {
                    1 => first_gate.take(),
                    2 => second_gate.take(),
                    _ => None,
                };
                async move {
                    report.send(value).unwrap();
                    if value == 2 {
                        request.reply(value)?;
                        gate.unwrap().await.unwrap();
                        return Ok(());
                    }
                    if let Some(gate) = gate {
                        gate.await.unwrap();
                    }
                    request.reply(value)
                }
            })
    })
    .await
    .unwrap();

    let bus = vx.event_bus();
    let first_bus = bus.clone();
    let first = tokio::spawn(async move { first_bus.request(&WORK, 1).await });
    let timeout = Duration::from_secs(2);
    assert_eq!(
        tokio::time::timeout(timeout, started.recv()).await.unwrap(),
        Some(1)
    );
    assert_eq!(
        tokio::time::timeout(timeout, bus.request(&WORK, 2))
            .await
            .unwrap()
            .unwrap(),
        2
    );
    assert_eq!(started.recv().await, Some(2));
    assert!(!first.is_finished());

    let mut third = Box::pin(bus.request(&WORK, 3));
    assert!(futures::poll!(third.as_mut()).is_pending());
    let mut fourth = Box::pin(bus.request(&WORK, 4));
    assert!(futures::poll!(fourth.as_mut()).is_pending());
    let diagnostics = vx.diagnostics();
    assert_eq!(
        (diagnostics.queued_messages, diagnostics.waiting_senders),
        (1, 1)
    );
    drop(fourth);

    release_second.send(()).unwrap();
    assert_eq!(
        tokio::time::timeout(timeout, third).await.unwrap().unwrap(),
        3
    );
    assert_eq!(started.recv().await, Some(3));
    let mut closed = Box::pin(subscription.unregister());
    assert!(futures::poll!(closed.as_mut()).is_pending());
    release_first.send(()).unwrap();
    assert_eq!(first.await.unwrap().unwrap(), 1);
    closed.await.unwrap();
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn publish_rechecks_admission_after_reentrant_clone(runtime: VertxRuntime) {
    // Clone is user code and may revoke the reservation before commit.
    struct Revoke(Subscription);
    impl Clone for Revoke {
        fn clone(&self) -> Self {
            self.0.request_unregister();
            Self(self.0.clone())
        }
    }
    const A: MessageAddress<Revoke> = MessageAddress::new("revoke");
    let vx = runtime.vertx();
    let subscription = call_on_context(vx, |v| v.consumer(&A)?.handler(|_| Ok(())))
        .await
        .unwrap();
    let report = vx
        .event_bus()
        .publish(&A, Revoke(subscription.clone()))
        .unwrap();
    assert_eq!(
        report,
        PublishReport {
            enqueued: 0,
            dropped: 1
        }
    );
    subscription.closed().await.unwrap();
    let snapshot = vx.diagnostics();
    assert_eq!(
        snapshot.active_consumers + snapshot.reserved_slots + snapshot.queued_messages,
        0
    );
    runtime.close().await.unwrap();
}

#[rstest]
#[case::sync(true, 1, false)]
#[case::serial(false, 1, false)]
#[case::concurrent(false, 4, false)]
#[case::unregister(true, 1, true)]
#[tokio::test]
async fn busy_worker_subscription_shares_the_context(
    #[case] immediate: bool,
    #[case] limit: usize,
    #[case] unregister: bool,
) {
    const ADDRESS: MessageAddress<usize> = MessageAddress::new("always-ready");
    const TOTAL: usize = 10_000;
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let deploy = runtime
        .vertx()
        .deploy_worker(super::support::worker(move |ctx| async move {
            let count = Arc::new(AtomicUsize::new(0));
            let processed = count.clone();
            let sender = ctx.event_bus().sender(&ADDRESS);
            let (done, finished) = oneshot::channel();
            let mut done = Some(done);
            let mut consume = move |message: Envelope<usize>| {
                let index = message.into_body();
                assert_eq!(processed.fetch_add(1, Ordering::Relaxed), index);
                if index + 1 == TOTAL {
                    done.take().unwrap().send(()).unwrap();
                } else {
                    sender.try_send(index + 1).unwrap();
                }
                Ok(())
            };
            let consumer =
                ctx.consumer_with(&ADDRESS, ConsumerOptions::new().with_max_in_flight(limit))?;
            let subscription = if immediate {
                consumer.handler(consume)?
            } else {
                consumer.handler(move |m| std::future::ready(consume(m)))?
            };
            ctx.event_bus().try_send(&ADDRESS, 0).unwrap();
            // Both tasks are queued before the first callback. Only a yield in
            // the subscription can let this heartbeat run before the last message.
            let progress = count.clone();
            let heartbeat = ctx.spawn(async move {
                let first = progress.load(Ordering::Relaxed);
                tokio::task::yield_now().await;
                let second = progress.load(Ordering::Relaxed);
                if unregister {
                    subscription.unregister().await.unwrap();
                }
                (first, second)
            })?;
            let (first, second) = heartbeat.await?;
            assert!(
                (1..=64).contains(&first),
                "first heartbeat after {first} messages"
            );
            assert!(first < second && second < TOTAL);
            if unregister {
                assert_eq!(count.load(Ordering::Relaxed), second);
                assert!(finished.await.is_err());
            } else {
                finished.await.unwrap();
                assert_eq!(count.load(Ordering::Relaxed), TOTAL);
            }
            Ok(())
        }));
    tokio::time::timeout(Duration::from_secs(5), deploy)
        .await
        .unwrap()
        .unwrap();
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn queued_close_cancels_a_busy_worker_subscription() {
    const ADDRESS: MessageAddress<usize> = MessageAddress::new("busy-close");
    let runtime = Arc::new(
        VertxRuntime::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .shutdown_options(vertx_rs::runtime::ShutdownOptions {
                task_drain_grace: Duration::ZERO,
            })
            .build()
            .unwrap(),
    );
    let count = Arc::new(AtomicUsize::new(0));
    let processed = count.clone();
    let mut owner = Some(runtime.clone());
    let vx = runtime.vertx();
    vx.deploy_worker(super::support::worker(move |ctx| async move {
        let scope = ctx.scope();
        let sender = ctx.event_bus().sender(&ADDRESS);
        ctx.consumer(&ADDRESS)?.handler(move |message| {
            if let Some(runtime) = owner.take() {
                scope.spawn(async move { runtime.request_close().unwrap() })?;
            }
            let index = message.into_body();
            processed.fetch_add(1, Ordering::Relaxed);
            if index < 10_000 {
                sender.try_send(index + 1).unwrap();
            }
            Ok(())
        })?;
        Ok(())
    }))
    .await
    .unwrap();
    vx.event_bus().send(&ADDRESS, 0).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), runtime.closed())
        .await
        .unwrap()
        .unwrap();
    assert!((1..=64).contains(&count.load(Ordering::Relaxed)));
    assert_eq!(vx.diagnostics().active_consumers, 0);
    assert_eq!(vx.diagnostics().active_tasks, 0);
}
