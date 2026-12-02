//! Typed routing, delivery, request/reply and bounded queue admission.

use super::support::{capture, echo, local, observe, observe_on_instance, vx};
use rstest::rstest;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::{Semaphore, mpsc, oneshot};
use vertx_rs::{
    Consumer, ConsumerOptions, DeliveryOptions, DiagnosticsOptions, ExecutionInfo, MessageAddress,
    PublishReport, RequestAddress, Subscription, Vertx, VertxError,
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
    let gate = Arc::new(Semaphore::new(0));
    let (task, mut observed) = observe_on_instance(
        &vx,
        bus.consumer_with(&ADDRESS, ConsumerOptions::new().with_capacity(1))
            .unwrap(),
        Some(gate.clone()),
    )
    .await;
    bus.send(&ADDRESS, Reading(0)).await.unwrap();
    assert_eq!(observed.recv().await.unwrap().into_body().0, 0);
    vx.spawn(|vertx| async move {
        let bus = vertx.event_bus();
        assert!(
            matches!(bus.consumer(&OTHER_TYPE)?.handler(|_| Ok(())), Err(VertxError::TypeMismatch(address)) if address == ADDRESS.address())
        );
        assert!(
            matches!(bus.consumer(&REQUEST)?.handler(|_| Ok(())), Err(VertxError::TypeMismatch(address)) if address == ADDRESS.address())
        );
        Ok(())
    }).unwrap().await.unwrap();
    assert!(matches!(
        bus.try_send(&OTHER_TYPE, 0),
        Err(VertxError::TypeMismatch(_))
    ));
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
    gate.add_permits(1);
    let first = observed.recv().await.unwrap();
    assert_eq!(first.body().0, 1);
    assert_eq!(first.headers().get("path"), Some("try_send"));
    pending.await.unwrap();
    gate.add_permits(1);
    assert_eq!(observed.recv().await.unwrap().into_body().0, 2);
    assert_eq!(vx.diagnostics().queued_messages, 0);

    let mut sink = bus
        .sink_with(&ADDRESS, DeliveryOptions::new().header("path", "sink"))
        .unwrap();
    sink.send(Reading(3)).await.unwrap();
    gate.add_permits(1);
    let third = observed.recv().await.unwrap();
    assert_eq!(third.body().0, 3);
    assert_eq!(third.headers().get("path"), Some("sink"));
    gate.add_permits(1);
    task.unregister().await.unwrap();
    assert!(vx.diagnostics().queues.is_empty());
    let _replacement = observe_on_instance(&vx, bus.consumer(&OTHER_TYPE).unwrap(), None).await;
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn message_consumer_and_sink_own_their_runtime_address(vx: Vertx) {
    use futures::SinkExt;

    let bus = vx.event_bus();
    let (consumer, mut sink) = {
        let name = String::from("reading.runtime");
        let address = MessageAddress::<u32>::new(&name);
        (bus.consumer(&address).unwrap(), bus.sink(&address).unwrap())
    };
    let name = String::from("reading.runtime");
    assert_eq!(consumer.address(), name);
    let (_task, mut observed) = observe_on_instance(&vx, consumer, None).await;
    let address = MessageAddress::new(&name);
    let report = bus.publish(&address, 1u32).unwrap();
    assert_eq!(report.enqueued, 1);
    assert_eq!(report.dropped, 0);
    assert_eq!(observed.recv().await.unwrap().into_body(), 1);
    sink.send(2).await.unwrap();
    assert_eq!(observed.recv().await.unwrap().into_body(), 2);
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
    let gate = Arc::new(Semaphore::new(0));
    let (_full, mut full) = observe_on_instance(
        &vx,
        bus.consumer_with(&ADDRESS, ConsumerOptions::new().with_capacity(1))
            .unwrap(),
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
    let (_ready, mut ready) = observe_on_instance(&vx, bus.consumer(&ADDRESS).unwrap(), None).await;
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
    assert_eq!(ready.recv().await.unwrap().body().value, 1);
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
    gate.add_permits(1);
    assert_eq!(full.recv().await.unwrap().body().value, 1);
    assert_eq!(clones.load(Ordering::SeqCst), 3);
    assert_eq!(vx.diagnostics().broadcast_dropped, 1);
    bus.send(&ADDRESS, reading(3)).await.unwrap();
    gate.add_permits(1);
    assert_eq!(full.recv().await.unwrap().body().value, 3);
    bus.send(&ADDRESS, reading(4)).await.unwrap();
    assert_eq!(ready.recv().await.unwrap().body().value, 4);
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
    let (enqueued, dropped, mut observed) = vx
        .spawn(|vertx| async move {
            let bus = vertx.event_bus();
            let (_task, observed) = observe(
                bus.consumer_with(&BROADCAST, ConsumerOptions::new().with_capacity(1))?,
                None,
            )?;
            // Synchronous sends in the registration poll happen before the handler runs.
            Ok((
                bus.publish(&BROADCAST, 1)?,
                bus.publish(&BROADCAST, 2)?,
                observed,
            ))
        })
        .unwrap()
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
            bus.consumer(&CALLER)?.processor(move |env| {
                let bus = bus.clone();
                async move {
                    let response = bus.request(&UPSTREAM, env.body().clone()).await?;
                    env.reply(response)
                }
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
                vertx.event_bus().consumer(&LATE)?.handler(|_| Ok(())),
                Err(VertxError::DeploymentTerminated(id)) if id == deployment.id()
            ));
            assert!(matches!(
                self.0.take().unwrap().handler(|_| Ok(())),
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
        async move { observe(bus.consumer(&SHARED)?, None) }
    };
    let (removed, _) = first.spawn(register()).unwrap().await.unwrap();
    let (_retained, mut retained) = second.spawn(register()).unwrap().await.unwrap();
    let (_instance, mut instance) =
        observe_on_instance(&vx, bus.consumer(&SHARED).unwrap(), None).await;

    first.stop().await.unwrap();

    assert_eq!(vx.diagnostics().active_consumers, 2);
    bus.publish(&SHARED, 42).unwrap();
    assert_eq!(retained.recv().await.unwrap().into_body(), 42);
    assert_eq!(instance.recv().await.unwrap().into_body(), 42);
    assert!(matches!(
        removed.closed().await,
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
    let candidate = other_bus.consumer(&FOREIGN).unwrap();
    let id = vx
        .deploy(move || {
            local(move |_| async move {
                assert!(matches!(
                    other_bus.consumer(&FOREIGN)?.handler(|_| Ok(())),
                    Err(VertxError::ContextMismatch)
                ));
                own_bus.consumer(&OWNED)?.handler(|_| Ok(()))?;
                Ok(())
            })
        })
        .await
        .unwrap();
    assert!(matches!(
        other.event_bus().try_send(&FOREIGN, 42),
        Err(VertxError::NoConsumer(_))
    ));
    let (_handler, mut observed) = observe_on_instance(&other, candidate, None).await;
    id.stop().await.unwrap();
    assert!(matches!(
        vx.event_bus().try_send(&OWNED, 42),
        Err(VertxError::NoConsumer(_))
    ));
    other.event_bus().try_send(&FOREIGN, 42).unwrap();
    assert_eq!(observed.recv().await.unwrap().into_body(), 42);

    other.close().await.unwrap();
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn a_consumer_is_routable_only_after_its_handler_starts(vx: Vertx) {
    const DROP: MessageAddress<()> = MessageAddress::new("drop");
    let bus = vx.event_bus();
    let consumer = bus.consumer(&DROP).unwrap();
    assert_eq!(vx.diagnostics().active_consumers, 0);
    assert!(matches!(
        bus.try_send(&DROP, ()),
        Err(VertxError::NoConsumer(_))
    ));
    assert_eq!(bus.publish(&DROP, ()).unwrap(), PublishReport::default());
    assert!(matches!(
        bus.consumer(&DROP).unwrap().handler(|_| Ok(())),
        Err(VertxError::ContextMismatch)
    ));
    assert_eq!(vx.diagnostics().active_consumers, 0);
    let (task, mut observed) = observe_on_instance(&vx, consumer, None).await;
    bus.try_send(&DROP, ()).unwrap();
    observed.recv().await.unwrap();
    task.unregister().await.unwrap();
    assert_eq!(vx.diagnostics().active_consumers, 0);
    assert!(matches!(
        bus.send(&DROP, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn local_callback_can_start_its_own_unregister(vx: Vertx) {
    const SELF: MessageAddress<()> = MessageAddress::new("self-unregister");
    let (own, handle) = oneshot::channel::<Subscription>();
    let (finished, mut dropped) = oneshot::channel();
    let (subscription, same_context_waiter) = vx
        .spawn(move |vertx| async move {
            let execution = ExecutionInfo::current().unwrap();
            let thread = std::thread::current().id();
            let local = Rc::new(());
            let on_drop = std::mem::DropGuard::new(local, move |_| {
                assert_eq!(ExecutionInfo::current(), Some(execution));
                assert_eq!(std::thread::current().id(), thread);
                finished.send(()).unwrap();
            });
            let mut pending = Some((handle, on_drop));
            let subscription = vertx
                .event_bus()
                .consumer(&SELF)?
                .processor_local(move |_| {
                    let (handle, on_drop) = pending.take().expect("exactly one callback");
                    async move {
                        let _on_drop = on_drop;
                        let subscription = handle.await.unwrap();
                        assert!(matches!(
                            subscription.unregister().await,
                            Err(VertxError::WouldDeadlock)
                        ));
                        Ok(())
                    }
                })?;
            let waiter = vertx.spawn_local(subscription.closed())?;
            Ok((subscription, waiter))
        })
        .unwrap()
        .await
        .unwrap();
    assert!(own.send(subscription.clone()).is_ok());
    let bus = vx.event_bus();
    bus.send(&SELF, ()).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), same_context_waiter)
        .await
        .unwrap()
        .unwrap();
    subscription.closed().await.unwrap();
    dropped.try_recv().unwrap();
    assert!(matches!(
        bus.try_send(&SELF, ()),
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
            bus.consumer(&DOUBLE)?.handler(|env| {
                let n = *env.body() * 2;
                env.reply(n)
            })?;
            bus.consumer(&FORWARD)?.processor(move |env| {
                let bus = bus.clone();
                async move {
                    let n = bus.request(&DOUBLE, *env.body()).await?;
                    env.reply(n)
                }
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
    let (_task, mut observed) = observe_on_instance(
        &vx,
        bus.consumer(&FULL).unwrap(),
        Some(Arc::new(Semaphore::new(0))),
    )
    .await;
    bus.send(&FULL, ()).await.unwrap();
    observed.recv().await.unwrap();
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

#[rstest]
#[case::default_serial(1, None)]
#[case::two_in_flight(2, Some(2))]
#[tokio::test]
async fn handler_respects_the_limit_before_dequeueing(
    vx: Vertx,
    #[case] limit: u8,
    #[case] configured: Option<usize>,
) {
    const WORK: RequestAddress<u8, u8> = RequestAddress::new("in-flight-limit");
    let (entered, mut started) = mpsc::unbounded_channel();
    let gate = Arc::new(Semaphore::new(0));
    let handler_gate = gate.clone();
    let deployment = vx
        .deploy(move || {
            local(move |vertx| async move {
                let mut options = ConsumerOptions::new().with_capacity(1);
                if let Some(concurrency) = configured {
                    options = options.with_concurrency(concurrency);
                }
                let consumer = vertx.event_bus().consumer_with(&WORK, options)?;
                let context_id = ExecutionInfo::current().unwrap().context_id;
                let thread = std::thread::current().id();
                consumer.processor(move |request| {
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
                Ok(())
            })
        })
        .await
        .unwrap();
    let bus = vx.event_bus();
    let mut pending = Vec::new();
    for value in 1..=limit {
        let request_bus = bus.clone();
        pending.push(tokio::spawn(async move {
            request_bus.request(&WORK, value).await
        }));
        assert_eq!(started.recv().await.unwrap(), value);
    }
    let next = bus.request(&WORK, limit + 1);
    tokio::pin!(next);
    assert!(futures::poll!(&mut next).is_pending());
    deployment
        .single_member()
        .unwrap()
        .spawn(async { Ok(()) })
        .unwrap()
        .await
        .unwrap();
    assert_eq!(vx.diagnostics().queued_messages, 1);
    assert!(matches!(
        started.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    gate.add_permits(1);
    assert_eq!(started.recv().await.unwrap(), limit + 1);
    gate.add_permits(usize::from(limit));
    for (index, request) in pending.into_iter().enumerate() {
        assert_eq!(request.await.unwrap().unwrap(), index as u8 + 1);
    }
    assert_eq!(next.await.unwrap(), limit + 1);
    assert_eq!(vx.diagnostics().queued_messages, 0);
    vx.close().await.unwrap();
}

#[rstest]
#[case::zero_capacity(ConsumerOptions::new().with_capacity(0))]
#[case::above_semaphore_limit(ConsumerOptions::new().with_capacity(usize::MAX))]
#[case::zero_concurrency(ConsumerOptions::new().with_concurrency(0))]
#[tokio::test]
async fn invalid_consumer_options_are_rejected(#[case] options: ConsumerOptions, vx: Vertx) {
    const INVALID: MessageAddress<()> = MessageAddress::new("invalid");
    assert!(matches!(
        vx.event_bus().consumer_with(&INVALID, options),
        Err(VertxError::InvalidOptions(_))
    ));
    vx.close().await.unwrap();
}
