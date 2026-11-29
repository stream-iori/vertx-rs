//! Typed routing, delivery, request/reply and bounded queue admission.

use super::support::{capture, echo, local, vx};
use rstest::rstest;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{
    ConsumerOptions, DeliveryOptions, DiagnosticsOptions, ExecutionInfo, MessageAddress,
    PublishReport, RequestAddress, RequestOptions, Vertx, VertxError,
};

#[rstest]
#[tokio::test]
async fn typed_notification_uses_the_same_route_and_capacity_for_all_send_paths(vx: Vertx) {
    use futures::SinkExt;

    struct Reading(u32);
    const ADDRESS: MessageAddress<Reading> = MessageAddress::new("typed-reading");
    const OTHER_TYPE: MessageAddress<u32> = MessageAddress::new("typed-reading");
    const REQUEST: RequestAddress<Reading, u32> = RequestAddress::new("typed-reading");
    let bus = vx.event_bus();
    let mut inbox = bus
        .consumer_with(&ADDRESS, ConsumerOptions::new().with_capacity(1))
        .unwrap();
    assert!(
        matches!(bus.consumer(&OTHER_TYPE), Err(VertxError::TypeMismatch(address)) if address == ADDRESS.address())
    );
    assert!(
        matches!(bus.request_consumer(&REQUEST), Err(VertxError::TypeMismatch(address)) if address == ADDRESS.address())
    );
    bus.try_send_with(
        &ADDRESS,
        Reading(1),
        DeliveryOptions::new().header("path", "try_send"),
    )
    .unwrap();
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

    let mut sink = bus
        .sink_with(&ADDRESS, DeliveryOptions::new().header("path", "sink"))
        .unwrap();
    sink.send(Reading(3)).await.unwrap();
    let third = inbox.recv().await.unwrap().unwrap();
    assert_eq!(third.body().0, 3);
    assert_eq!(third.headers().get("path"), Some("sink"));
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn typed_publish_preserves_headers_and_skips_the_full_subscriber(vx: Vertx) {
    const ADDRESS: MessageAddress<u32> = MessageAddress::new("typed-broadcast");
    let bus = vx.event_bus();
    let mut full = bus
        .consumer_with(&ADDRESS, ConsumerOptions::new().with_capacity(1))
        .unwrap();
    let mut ready = bus.consumer(&ADDRESS).unwrap();
    bus.publish(&ADDRESS, 1).unwrap();
    assert_eq!(ready.recv().await.unwrap().unwrap().into_body(), 1);
    let report = bus
        .publish_with(
            &ADDRESS,
            2,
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
    let message = ready.recv().await.unwrap().unwrap();
    assert_eq!(*message.body(), 2);
    assert_eq!(message.headers().get("path"), Some("publish"));
    assert_eq!(full.recv().await.unwrap().unwrap().into_body(), 1);
    assert_eq!(vx.diagnostics().broadcast_dropped, 1);
    vx.close().await.unwrap();
}

#[tokio::test]
async fn publish_reports_admission_with_diagnostics_disabled() {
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
        bus.publish("broadcast", 1u32).unwrap(),
        PublishReport::default()
    );
    let mut inbox = bus
        .consumer_with::<u32>("broadcast", ConsumerOptions::new().with_capacity(1))
        .unwrap();
    let enqueued = bus.publish("broadcast", 1u32).unwrap();
    let dropped = bus.publish("broadcast", 2u32).unwrap();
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
    echo(&vx, "upstream").await;
    vx.deploy(|| {
        local(|vertx| async move {
            let bus = vertx.event_bus();
            let mut inbox = bus.consumer::<String>("caller")?;
            vertx.spawn_local(async move {
                while let Some(env) = inbox.recv().await? {
                    let response: String = bus.request("upstream", env.body().clone()).await?;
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
            .request::<_, String>("caller", "hello".to_owned())
            .await
            .unwrap(),
        "hello"
    );
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn registration_in_stopping_deployment_is_rejected(vx: Vertx) {
    struct LateConsumer;
    impl vertx_rs::Verticle for LateConsumer {
        async fn start(&mut self, _vertx: &Vertx) -> vertx_rs::Result<()> {
            Ok(())
        }
        async fn stop(&mut self, vertx: &Vertx) -> vertx_rs::Result<()> {
            let deployment = vertx.current_deployment().unwrap();
            assert!(matches!(
                vertx.event_bus().consumer::<()>("late"),
                Err(VertxError::DeploymentTerminated(id)) if id == deployment.id()
            ));
            Ok(())
        }
    }
    let deployment = vx.deploy(|| LateConsumer).await.unwrap();
    deployment.stop().await.unwrap();
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn undeploy_removes_only_its_own_subscribers(vx: Vertx) {
    let (first, _) = capture(&vx).await;
    let (second, _) = capture(&vx).await;
    let bus = vx.event_bus();
    let register = || {
        let bus = bus.clone();
        async move { bus.consumer::<u32>("shared") }
    };
    let mut removed = first.spawn(register()).unwrap().await.unwrap();
    let mut retained = second.spawn(register()).unwrap().await.unwrap();
    let mut unbound = bus.consumer::<u32>("shared").unwrap();

    first.stop().await.unwrap();

    // Check the registry before polling or dropping the removed receiver.
    assert_eq!(vx.diagnostics().active_consumers, 2);
    bus.publish("shared", 42u32).unwrap();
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
                let bound = own_bus.consumer::<u32>("owned")?;
                let unbound = other_bus.consumer::<u32>("foreign")?;
                registered.send((bound, unbound)).ok();
                Ok(())
            })
        })
        .await
        .unwrap();
    let (mut bound, mut unbound) = ready.await.unwrap();

    id.stop().await.unwrap();
    assert!(matches!(
        vx.event_bus().try_send("owned", 42u32),
        Err(VertxError::NoConsumer(_))
    ));
    assert!(matches!(
        bound.recv().await,
        Err(VertxError::DeploymentTerminated(owner)) if owner == id.members()[0].id()
    ));
    other.event_bus().try_send("foreign", 42u32).unwrap();
    assert_eq!(unbound.recv().await.unwrap().unwrap().into_body(), 42);

    other.close().await.unwrap();
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn publish_delivers_to_all_subscribers(vx: Vertx) {
    let bus = vx.event_bus();
    let mut a = bus.consumer::<u32>("pub").unwrap();
    let mut b = bus.consumer::<u32>("pub").unwrap();
    bus.publish("pub", 7u32).unwrap();
    assert_eq!(a.recv().await.unwrap().unwrap().into_body(), 7);
    assert_eq!(b.recv().await.unwrap().unwrap().into_body(), 7);
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn send_with_no_consumer_errors(vx: Vertx) {
    assert!(matches!(
        vx.event_bus().send("missing", ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn request_timeout_fires(vx: Vertx) {
    let bus = vx.event_bus();
    let address = String::from("timeout");
    let _consumer = bus.consumer::<()>(&address).unwrap();
    assert!(matches!(
        bus.request_with::<_, ()>(
            &address,
            (),
            RequestOptions::new().with_timeout(Duration::from_millis(5))
        )
        .await,
        Err(VertxError::Timeout(_))
    ));
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn dropping_consumer_unregisters(vx: Vertx) {
    let consumer = vx.event_bus().consumer::<()>("drop").unwrap();
    drop(consumer);
    assert!(matches!(
        vx.event_bus().try_send("drop", ()),
        Err(VertxError::NoConsumer(_))
    ));
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn consumer_handler_dispatches_envelopes(vx: Vertx) {
    echo(&vx, "handler").await;
    for n in 0..10 {
        assert_eq!(
            vx.event_bus()
                .request::<_, String>("handler", n.to_string())
                .await
                .unwrap(),
            n.to_string()
        );
    }
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn consumer_handler_unregisters_on_undeploy(vx: Vertx) {
    let id = echo(&vx, "handler").await;
    id.stop().await.unwrap();
    assert!(matches!(
        vx.event_bus().try_send("handler", "x".to_owned()),
        Err(VertxError::NoConsumer(_))
    ));
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn message_passing_between_consumer_tasks(vx: Vertx) {
    vx.deploy(|| {
        local(|vertx| async move {
            let bus = vertx.event_bus();
            let mut double = bus.consumer::<u32>("double")?;
            vertx.spawn_local(async move {
                while let Some(env) = double.recv().await? {
                    let n = *env.body() * 2;
                    env.reply(n)?;
                }
                Ok(())
            })?;
            let mut forward = bus.consumer::<u32>("forward")?;
            vertx.spawn_local(async move {
                while let Some(env) = forward.recv().await? {
                    let n: u32 = bus.request("double", *env.body()).await?;
                    env.reply(n)?;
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
            .request::<_, u32>("forward", 21u32)
            .await
            .unwrap(),
        42
    );
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn delivery_options_headers_round_trip(vx: Vertx) {
    vx.deploy(|| {
        local(|vertx| async move {
            let mut inbox = vertx.event_bus().consumer::<()>("headers")?;
            vertx.spawn_local(async move {
                while let Some(env) = inbox.recv().await? {
                    assert_eq!(
                        env.headers().get_all("tag").collect::<Vec<_>>(),
                        vec!["a", "b"]
                    );
                    env.reply_with(42u32, DeliveryOptions::new().header("reply", "yes"))?;
                }
                Ok(())
            })?;
            Ok(())
        })
    })
    .await
    .unwrap();
    let reply = vx
        .event_bus()
        .request_message_with::<_, u32>(
            "headers",
            (),
            RequestOptions::new().header("tag", "a").header("tag", "b"),
        )
        .await
        .unwrap();
    let (body, headers) = reply.into_parts();
    assert_eq!(body, 42);
    assert_eq!(headers.get("reply"), Some("yes"));
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn request_timeout_includes_waiting_for_full_queue(vx: Vertx) {
    let bus = vx.event_bus();
    let _consumer = bus.consumer::<u32>("full").unwrap();
    for n in 0..256u32 {
        bus.try_send("full", n).unwrap();
    }
    assert!(matches!(
        bus.try_send("full", 999u32),
        Err(VertxError::QueueFull(_))
    ));
    let result = tokio::time::timeout(
        Duration::from_millis(200),
        bus.request_with::<_, ()>(
            "full",
            999u32,
            RequestOptions::new().with_timeout(Duration::from_millis(5)),
        ),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(VertxError::Timeout(_))));
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn recipient_failure_and_late_reply_are_explicit(vx: Vertx) {
    vx.deploy(|| {
        local(|vertx| async move {
            let mut inbox = vertx.event_bus().consumer::<()>("business")?;
            vertx.spawn_local(async move {
                while let Some(env) = inbox.recv().await? {
                    env.fail(409, "conflict")?;
                }
                Ok(())
            })?;
            Ok(())
        })
    })
    .await
    .unwrap();
    assert!(matches!(
        vx.event_bus().request::<_, ()>("business", ()).await,
        Err(VertxError::RecipientFailure { code: 409, .. })
    ));
    let bus = vx.event_bus();
    let mut consumer = bus.consumer::<()>("late").unwrap();
    let b = bus.clone();
    let job = tokio::spawn(async move {
        b.request_with::<_, ()>(
            "late",
            (),
            RequestOptions::new().with_timeout(Duration::from_millis(5)),
        )
        .await
    });
    let env = consumer.recv().await.unwrap().unwrap();
    assert!(matches!(job.await.unwrap(), Err(VertxError::Timeout(_))));
    assert!(matches!(env.reply(()), Err(VertxError::ReplyClosed)));
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn type_conflicts_are_rejected_at_registration(vx: Vertx) {
    let bus = vx.event_bus();
    let a = bus.consumer::<u32>("typed").unwrap();
    assert!(matches!(
        bus.consumer::<String>("typed"),
        Err(VertxError::TypeMismatch(_))
    ));
    assert!(matches!(
        bus.try_send("typed", "bad".to_owned()),
        Err(VertxError::TypeMismatch(_))
    ));
    drop(a);
    assert!(bus.consumer::<String>("typed").is_ok());
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn broadcast_drops_only_full_subscriber_and_send_round_robins(vx: Vertx) {
    let bus = vx.event_bus();
    let mut a = bus.consumer::<u32>("pub").unwrap();
    let mut b = bus.consumer::<u32>("pub").unwrap();
    for n in 0..256u32 {
        bus.publish("pub", n).unwrap();
        assert_eq!(b.recv().await.unwrap().unwrap().into_body(), n);
    }
    bus.publish("pub", 999u32).unwrap();
    assert_eq!(b.recv().await.unwrap().unwrap().into_body(), 999);
    for n in 0..256u32 {
        assert_eq!(a.recv().await.unwrap().unwrap().into_body(), n);
    }
    bus.send("pub", 1u32).await.unwrap();
    bus.send("pub", 2u32).await.unwrap();
    assert_eq!(a.recv().await.unwrap().unwrap().into_body(), 1);
    assert_eq!(b.recv().await.unwrap().unwrap().into_body(), 2);
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn closing_unblocks_senders_waiting_for_capacity(vx: Vertx) {
    let bus = vx.event_bus();
    let _c = bus.consumer::<()>("full").unwrap();
    for _ in 0..256 {
        bus.try_send("full", ()).unwrap();
    }
    let b = bus.clone();
    let send = tokio::spawn(async move { b.send("full", ()).await });
    vx.close().await.unwrap();
    assert!(matches!(send.await.unwrap(), Err(VertxError::VertxClosed)));
}

#[tokio::test]
async fn receive_loop_waits_for_each_message_before_the_next() {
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
    vx.deploy(move || {
        local(move |vertx| async move {
            let mut first = Some((entered, wait));
            let mut done = Some(done);
            let mut history = Vec::<Rc<u8>>::new();
            let context_id = ExecutionInfo::current().unwrap().context_id;
            let thread = std::thread::current().id();
            let mut inbox = vertx.event_bus().consumer::<u8>("serial-future")?;
            vertx.spawn_local(async move {
                while let Some(env) = inbox.recv().await? {
                    assert_eq!(ExecutionInfo::current().unwrap().context_id, context_id);
                    assert_eq!(std::thread::current().id(), thread);
                    observed.fetch_add(1, Ordering::SeqCst);
                    let history = &mut history;
                    history.push(Rc::new(*env.body()));
                    if let Some((entered, wait)) = first.take() {
                        entered.send(()).unwrap();
                        wait.await.unwrap();
                    }
                    assert_eq!(ExecutionInfo::current().unwrap().context_id, context_id);
                    assert_eq!(std::thread::current().id(), thread);
                    if *env.body() == 1 {
                        env.reply(**history.last().unwrap())?;
                    } else {
                        let values = history.iter().map(|value| **value).collect::<Vec<_>>();
                        done.take().unwrap().send(values).unwrap();
                    }
                }
                Ok(())
            })?;
            Ok(())
        })
    })
    .await
    .unwrap();
    let bus = vx.event_bus();
    let first_bus = bus.clone();
    let first = tokio::spawn(async move { first_bus.request::<_, u8>("serial-future", 1u8).await });
    started.await.unwrap();
    // Enqueue the second message, then run another task on the same EventLoop.
    bus.send("serial-future", 2u8).await.unwrap();
    let (ctx, _) = capture(&vx).await;
    ctx.spawn(async { Ok(()) }).unwrap().await.unwrap();
    assert_eq!(seen.load(Ordering::SeqCst), 1);
    release.send(()).unwrap();
    assert_eq!(first.await.unwrap().unwrap(), 1);
    assert_eq!(finished.await.unwrap(), [1, 2]);
    vx.close().await.unwrap();
}

#[rstest]
#[case::zero(0)]
#[case::above_semaphore_limit(usize::MAX)]
#[tokio::test]
async fn invalid_consumer_capacity_is_rejected(#[case] capacity: usize, vx: Vertx) {
    assert!(matches!(
        vx.event_bus().consumer_with::<()>(
            "invalid",
            vertx_rs::ConsumerOptions::new().with_capacity(capacity)
        ),
        Err(VertxError::InvalidOptions(_))
    ));
    vx.close().await.unwrap();
}

#[tokio::test]
async fn consumer_capacity_and_waiting_sender_accounting() {
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(vertx_rs::DiagnosticsOptions {
            queue_details: true,
            ..Default::default()
        })
        .build()
        .unwrap();
    let bus = vx.event_bus();
    let mut consumer = bus
        .consumer_with::<u32>("small", vertx_rs::ConsumerOptions::new().with_capacity(1))
        .unwrap();
    bus.try_send("small", 1u32).unwrap();
    let mut send = Box::pin(bus.send("small", 2u32));
    assert!(futures::poll!(send.as_mut()).is_pending());
    assert!(futures::poll!(send.as_mut()).is_pending());
    let snapshot = vx.diagnostics();
    assert_eq!(
        (
            snapshot.queued_messages,
            snapshot.reserved_slots,
            snapshot.waiting_senders,
            snapshot.queue_full_events
        ),
        (1, 0, 1, 1)
    );
    assert_eq!(snapshot.queues[0].capacity, 1);
    drop(send);
    assert_eq!(vx.diagnostics().waiting_senders, 0);
    assert_eq!(consumer.recv().await.unwrap().unwrap().into_body(), 1);
    assert_eq!(vx.diagnostics().queued_messages, 0);
    drop(consumer);
    assert!(vx.diagnostics().queues.is_empty());
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn publish_does_not_clone_for_a_full_consumer(vx: Vertx) {
    struct CountClone(Arc<AtomicUsize>);
    impl Clone for CountClone {
        fn clone(&self) -> Self {
            self.0.fetch_add(1, Ordering::SeqCst);
            Self(self.0.clone())
        }
    }
    let bus = vx.event_bus();
    let full = bus
        .consumer_with::<CountClone>("copies", vertx_rs::ConsumerOptions::new().with_capacity(1))
        .unwrap();
    let clones = Arc::new(AtomicUsize::new(0));
    bus.try_send("copies", CountClone(clones.clone())).unwrap();
    let mut available = bus
        .consumer_with::<CountClone>("copies", vertx_rs::ConsumerOptions::new().with_capacity(2))
        .unwrap();
    bus.publish("copies", CountClone(clones.clone())).unwrap();
    assert_eq!(clones.load(Ordering::SeqCst), 1);
    assert!(available.recv().await.unwrap().is_some());
    assert_eq!(vx.diagnostics().broadcast_dropped, 1);
    drop(full);
    drop(available);
    vx.close().await.unwrap();
}
