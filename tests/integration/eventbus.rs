//! Typed routing, delivery, request/reply and bounded queue admission.

use super::support::{capture, echo, local, vx};
use rstest::rstest;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::oneshot;
use vertx_rs::{
    Consumer, ConsumerOptions, DeliveryOptions, DiagnosticsOptions, ExecutionInfo, MessageAddress,
    PublishReport, RequestAddress, Vertx, VertxError,
};

#[tokio::test]
async fn typed_notification_uses_the_same_route_and_capacity_for_all_send_paths() {
    use futures::SinkExt;

    struct Reading(u32);
    const ADDRESS: MessageAddress<Reading> = MessageAddress::new("typed-reading");
    const OTHER_TYPE: MessageAddress<u32> = MessageAddress::new("typed-reading");
    const REQUEST: RequestAddress<Reading, u32> = RequestAddress::new("typed-reading");
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(DiagnosticsOptions {
            queue_details: true,
            ..Default::default()
        })
        .build()
        .unwrap();
    let bus = vx.event_bus();
    let mut inbox = bus
        .consumer_with(&ADDRESS, ConsumerOptions::new().with_capacity(1))
        .unwrap();
    assert!(
        matches!(bus.consumer(&OTHER_TYPE), Err(VertxError::TypeMismatch(address)) if address == ADDRESS.address())
    );
    assert!(matches!(
        bus.try_send(&OTHER_TYPE, 0),
        Err(VertxError::TypeMismatch(_))
    ));
    assert!(
        matches!(bus.consumer(&REQUEST), Err(VertxError::TypeMismatch(address)) if address == ADDRESS.address())
    );
    bus.try_send_with(
        &ADDRESS,
        Reading(1),
        DeliveryOptions::new().header("path", "try_send"),
    )
    .unwrap();
    let mut cancelled = Box::pin(bus.send(&ADDRESS, Reading(2)));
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
    drop(cancelled);
    assert_eq!(vx.diagnostics().waiting_senders, 0);
    assert!(matches!(
        bus.try_send(&ADDRESS, Reading(2)),
        Err(VertxError::QueueFull(_))
    ));
    let pending = bus.send(&ADDRESS, Reading(2));
    tokio::pin!(pending);
    assert!(futures::poll!(&mut pending).is_pending());
    let first = inbox.recv().await.unwrap().unwrap();
    assert_eq!(first.body().0, 1);
    assert_eq!(first.headers().get("path"), Some("try_send"));
    pending.await.unwrap();
    assert_eq!(inbox.recv().await.unwrap().unwrap().into_body().0, 2);
    assert_eq!(vx.diagnostics().queued_messages, 0);

    let mut sink = bus
        .sink_with(&ADDRESS, DeliveryOptions::new().header("path", "sink"))
        .unwrap();
    sink.send(Reading(3)).await.unwrap();
    let third = inbox.recv().await.unwrap().unwrap();
    assert_eq!(third.body().0, 3);
    assert_eq!(third.headers().get("path"), Some("sink"));
    drop(inbox);
    assert!(vx.diagnostics().queues.is_empty());
    assert!(bus.consumer(&OTHER_TYPE).is_ok());
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn message_consumer_and_sink_own_their_runtime_address(vx: Vertx) {
    use futures::SinkExt;

    let bus = vx.event_bus();
    let (mut consumer, mut sink) = {
        let name = String::from("reading.runtime");
        let address = MessageAddress::<u32>::new(&name);
        (bus.consumer(&address).unwrap(), bus.sink(&address).unwrap())
    };
    let name = String::from("reading.runtime");
    assert_eq!(consumer.address(), name);
    let address = MessageAddress::new(&name);
    let report = bus.publish(&address, 1u32).unwrap();
    assert_eq!(report.enqueued, 1);
    assert_eq!(report.dropped, 0);
    assert_eq!(consumer.recv().await.unwrap().unwrap().into_body(), 1);
    sink.send(2).await.unwrap();
    assert_eq!(consumer.recv().await.unwrap().unwrap().into_body(), 2);
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn broadcast_and_round_robin_use_the_same_subscribers(vx: Vertx) {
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
    let mut full = bus
        .consumer_with(&ADDRESS, ConsumerOptions::new().with_capacity(1))
        .unwrap();
    let mut ready = bus.consumer(&ADDRESS).unwrap();
    let clones = Arc::new(AtomicUsize::new(0));
    let reading = |value| Reading {
        value,
        clones: clones.clone(),
    };
    assert_eq!(
        bus.publish(&ADDRESS, reading(1)).unwrap(),
        PublishReport {
            enqueued: 2,
            dropped: 0
        },
    );
    assert_eq!(ready.recv().await.unwrap().unwrap().body().value, 1);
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
    let (body, headers) = ready.recv().await.unwrap().unwrap().into_parts();
    assert_eq!(body.value, 2);
    assert_eq!(headers.get("path"), Some("publish"));
    assert_eq!(full.recv().await.unwrap().unwrap().body().value, 1);
    assert_eq!(clones.load(Ordering::SeqCst), 3);
    assert_eq!(vx.diagnostics().broadcast_dropped, 1);
    bus.send(&ADDRESS, reading(3)).await.unwrap();
    assert_eq!(full.recv().await.unwrap().unwrap().body().value, 3);
    bus.send(&ADDRESS, reading(4)).await.unwrap();
    assert_eq!(ready.recv().await.unwrap().unwrap().body().value, 4);
    vx.close().await.unwrap();
}

#[tokio::test]
async fn publish_reports_admission_with_diagnostics_disabled() {
    const BROADCAST: MessageAddress<u32> = MessageAddress::new("broadcast");
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(DiagnosticsOptions {
            enabled: false,
            ..DiagnosticsOptions::default()
        })
        .build()
        .unwrap();
    let bus = vx.event_bus();
    assert_eq!(
        bus.publish(&BROADCAST, 1).unwrap(),
        PublishReport::default()
    );
    let mut inbox = bus
        .consumer_with(&BROADCAST, ConsumerOptions::new().with_capacity(1))
        .unwrap();
    let enqueued = bus.publish(&BROADCAST, 1).unwrap();
    let dropped = bus.publish(&BROADCAST, 2).unwrap();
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
    assert_eq!(inbox.recv().await.unwrap().unwrap().into_body(), 1);
    assert_eq!(vx.diagnostics().broadcast_dropped, 0);
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn verticles_communicate_through_their_bound_buses(vx: Vertx) {
    const UPSTREAM: RequestAddress<String, String> = RequestAddress::new("upstream");
    const CALLER: RequestAddress<String, String> = RequestAddress::new("caller");
    echo(&vx, &UPSTREAM).await;
    vx.deploy(|| {
        local(|vertx| async move {
            let bus = vertx.event_bus();
            let mut inbox = bus.consumer(&CALLER)?;
            vertx.spawn_local(async move {
                while let Some(env) = inbox.recv().await? {
                    let response = bus.request(&UPSTREAM, env.body().clone()).await?;
                    env.reply(response)?;
                }
                Ok(())
            })?;
            Ok(())
        })
    })
    .await
    .unwrap();
    assert_eq!(
        vx.event_bus()
            .request(&CALLER, "hello".to_owned())
            .await
            .unwrap(),
        "hello"
    );
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn registration_in_stopping_deployment_is_rejected(vx: Vertx) {
    const LATE: MessageAddress<()> = MessageAddress::new("late");
    struct LateConsumer(Option<Consumer<()>>);
    impl vertx_rs::Verticle for LateConsumer {
        async fn start(&mut self, vertx: &Vertx) -> vertx_rs::Result<()> {
            self.0 = Some(vertx.event_bus().consumer(&LATE)?);
            Ok(())
        }
        async fn stop(&mut self, vertx: &Vertx) -> vertx_rs::Result<()> {
            let deployment = vertx.current_deployment().unwrap();
            assert!(matches!(
                vertx.event_bus().consumer(&LATE),
                Err(VertxError::DeploymentTerminated(id)) if id == deployment.id()
            ));
            assert!(matches!(
                self.0.take().unwrap().handler(async |_| Ok(())),
                Err(VertxError::DeploymentTerminated(id)) if id == deployment.id()
            ));
            Ok(())
        }
    }
    let deployment = vx.deploy(|| LateConsumer(None)).await.unwrap();
    deployment.stop().await.unwrap();
    assert_eq!(vx.diagnostics().active_consumers, 0);
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn undeploy_removes_only_its_own_subscribers(vx: Vertx) {
    const SHARED: MessageAddress<u32> = MessageAddress::new("shared");
    let (first, _) = capture(&vx).await;
    let (second, _) = capture(&vx).await;
    let bus = vx.event_bus();
    let register = || {
        let bus = bus.clone();
        async move { bus.consumer(&SHARED) }
    };
    let mut removed = first.spawn(register()).unwrap().await.unwrap();
    let mut retained = second.spawn(register()).unwrap().await.unwrap();
    let mut unbound = bus.consumer(&SHARED).unwrap();

    first.stop().await.unwrap();

    // Check the registry before polling or dropping the removed receiver.
    assert_eq!(vx.diagnostics().active_consumers, 2);
    bus.publish(&SHARED, 42).unwrap();
    assert_eq!(retained.recv().await.unwrap().unwrap().into_body(), 42);
    assert_eq!(unbound.recv().await.unwrap().unwrap().into_body(), 42);
    assert!(matches!(
        removed.recv().await,
        Err(VertxError::DeploymentTerminated(id)) if id == first.id()
    ));
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn instance_bus_only_binds_to_contexts_in_the_same_instance(vx: Vertx) {
    const OWNED: MessageAddress<u32> = MessageAddress::new("owned");
    const FOREIGN: MessageAddress<u32> = MessageAddress::new("foreign");
    let other = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let own_bus = vx.event_bus();
    let other_bus = other.event_bus();
    let (registered, ready) = oneshot::channel();
    let id = vx
        .deploy(move || {
            local(move |_| async move {
                let bound = own_bus.consumer(&OWNED)?;
                let unbound = other_bus.consumer(&FOREIGN)?;
                registered.send((bound, unbound)).ok();
                Ok(())
            })
        })
        .await
        .unwrap();
    let (mut bound, mut unbound) = ready.await.unwrap();

    id.stop().await.unwrap();
    assert!(matches!(
        vx.event_bus().try_send(&OWNED, 42),
        Err(VertxError::NoConsumer(_))
    ));
    assert!(matches!(
        bound.recv().await,
        Err(VertxError::DeploymentTerminated(owner)) if owner == id.members()[0].id()
    ));
    other.event_bus().try_send(&FOREIGN, 42).unwrap();
    assert_eq!(unbound.recv().await.unwrap().unwrap().into_body(), 42);

    other.close().await.unwrap();
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn dropping_consumer_or_failing_to_start_handler_unregisters(vx: Vertx) {
    const DROP: MessageAddress<()> = MessageAddress::new("drop");
    let bus = vx.event_bus();
    let consumer = bus.consumer(&DROP).unwrap();
    drop(consumer);
    assert!(matches!(
        bus.try_send(&DROP, ()),
        Err(VertxError::NoConsumer(_))
    ));
    assert!(matches!(
        bus.consumer(&DROP).unwrap().handler(async |_| Ok(())),
        Err(VertxError::ContextMismatch)
    ));
    assert_eq!(vx.diagnostics().active_consumers, 0);

    let (owner, _) = capture(&vx).await;
    let owner_bus = bus.clone();
    let inbox = owner
        .spawn(async move { owner_bus.consumer(&DROP) })
        .unwrap()
        .await
        .unwrap();
    vx.run_on_context(move |_| async move {
        assert!(matches!(
            inbox.handler(async |_| Ok(())),
            Err(VertxError::ContextMismatch)
        ));
        Ok(())
    })
    .unwrap()
    .await
    .unwrap();
    assert_eq!(vx.diagnostics().active_consumers, 0);
    assert!(matches!(
        bus.send(&DROP, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn message_passing_between_consumer_tasks(vx: Vertx) {
    const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");
    const FORWARD: RequestAddress<u32, u32> = RequestAddress::new("forward");
    vx.deploy(|| {
        local(|vertx| async move {
            let bus = vertx.event_bus();
            let mut double = bus.consumer(&DOUBLE)?;
            vertx.spawn_local(async move {
                while let Some(env) = double.recv().await? {
                    let n = *env.body() * 2;
                    env.reply(n)?;
                }
                Ok(())
            })?;
            let mut forward = bus.consumer(&FORWARD)?;
            vertx.spawn_local(async move {
                while let Some(env) = forward.recv().await? {
                    let n = bus.request(&DOUBLE, *env.body()).await?;
                    env.reply(n)?;
                }
                Ok(())
            })?;
            Ok(())
        })
    })
    .await
    .unwrap();
    assert_eq!(vx.event_bus().request(&FORWARD, 21).await.unwrap(), 42);
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn closing_unblocks_senders_waiting_for_capacity(vx: Vertx) {
    const FULL: MessageAddress<()> = MessageAddress::new("full");
    let bus = vx.event_bus();
    let _c = bus.consumer(&FULL).unwrap();
    for _ in 0..256 {
        bus.try_send(&FULL, ()).unwrap();
    }
    assert!(matches!(
        bus.try_send(&FULL, ()),
        Err(VertxError::QueueFull(_))
    ));
    let b = bus.clone();
    let (waiting, started) = oneshot::channel();
    let send = tokio::spawn(async move {
        let send = b.send(&FULL, ());
        tokio::pin!(send);
        assert!(futures::poll!(&mut send).is_pending());
        waiting.send(()).unwrap();
        send.await
    });
    started.await.unwrap();
    vx.close().await.unwrap();
    assert!(matches!(send.await.unwrap(), Err(VertxError::VertxClosed)));
}

#[tokio::test]
async fn handler_waits_for_each_message_before_the_next() {
    const SERIAL: RequestAddress<u8, u8> = RequestAddress::new("serial-future");
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()
        .unwrap();
    let (entered, started) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let (done, finished) = oneshot::channel();
    let seen = Arc::new(AtomicUsize::new(0));
    let observed = seen.clone();
    let deployment = vx
        .deploy(move || {
            local(move |vertx| async move {
                let mut first = Some((entered, wait));
                let mut done = Some(done);
                let mut history = Vec::new();
                let context_id = ExecutionInfo::current().unwrap().context_id;
                let thread = std::thread::current().id();
                vertx.event_bus().consumer(&SERIAL)?.handler(move |env| {
                    assert_eq!(ExecutionInfo::current().unwrap().context_id, context_id);
                    assert_eq!(std::thread::current().id(), thread);
                    observed.fetch_add(1, Ordering::SeqCst);
                    let value = *env.body();
                    history.push(value);
                    let first = first.take();
                    if value == 2 {
                        done.take()
                            .unwrap()
                            .send(std::mem::take(&mut history))
                            .unwrap();
                    }
                    async move {
                        if let Some((entered, wait)) = first {
                            entered.send(()).unwrap();
                            wait.await.unwrap();
                        }
                        assert_eq!(ExecutionInfo::current().unwrap().context_id, context_id);
                        assert_eq!(std::thread::current().id(), thread);
                        env.reply(value)
                    }
                })?;
                Ok(())
            })
        })
        .await
        .unwrap();
    let bus = vx.event_bus();
    let first_bus = bus.clone();
    let first = tokio::spawn(async move { first_bus.request(&SERIAL, 1).await });
    started.await.unwrap();
    // Poll the second request through admission while the first is still processing.
    let second = bus.request(&SERIAL, 2);
    tokio::pin!(second);
    assert!(futures::poll!(&mut second).is_pending());
    assert_eq!(vx.diagnostics().queued_messages, 1);
    deployment
        .single_member()
        .unwrap()
        .spawn(async { Ok(()) })
        .unwrap()
        .await
        .unwrap();
    assert_eq!(seen.load(Ordering::SeqCst), 1);
    release.send(()).unwrap();
    assert_eq!(first.await.unwrap().unwrap(), 1);
    assert_eq!(second.await.unwrap(), 2);
    assert_eq!(finished.await.unwrap(), [1, 2]);
    vx.close().await.unwrap();
}

#[rstest]
#[case::zero(0)]
#[case::above_semaphore_limit(usize::MAX)]
#[tokio::test]
async fn invalid_consumer_capacity_is_rejected(#[case] capacity: usize, vx: Vertx) {
    const INVALID: MessageAddress<()> = MessageAddress::new("invalid");
    assert!(matches!(
        vx.event_bus()
            .consumer_with(&INVALID, ConsumerOptions::new().with_capacity(capacity)),
        Err(VertxError::InvalidOptions(_))
    ));
    vx.close().await.unwrap();
}
