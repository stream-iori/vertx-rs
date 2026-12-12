//! Mailbox ownership, cancellation and automatic reply contracts.
use super::support::{runtime, start_local, worker};
use rstest::rstest;
use std::{
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};
use vertx_rs::{
    MessageAddress, RequestAddress, VertxError, VertxRuntime,
    eventbus::{ConsumerOptions, Envelope, Receiver, RequestOptions, TrySendError},
};

#[rstest]
#[tokio::test]
async fn only_the_registering_context_can_poll_and_cancelled_recv_preserves_messages(
    runtime: VertxRuntime,
) {
    const IN: MessageAddress<u32> = MessageAddress::new("in");
    let vx = runtime.vertx();
    let bus = vx.event_bus();
    assert!(matches!(
        bus.subscribe(&IN),
        Err(VertxError::ContextMismatch)
    ));
    let (give, rx) = oneshot::channel();
    let (_, (mut inbox, task)) = start_local(vx, move |v| async move {
        let bus = v.event_bus();
        assert!(matches!(
            bus.subscribe_with(&IN, 0),
            Err(VertxError::InvalidOptions(_))
        ));
        let mut inbox = bus.subscribe(&IN)?;
        tokio::select! { biased;
            _ = inbox.recv() => panic!("empty inbox"),
            _ = std::future::ready(()) => {}
        }
        let task = v.spawn_local(async move {
            let mut inbox: Receiver<Envelope<u32>> = rx.await.unwrap();
            let (msg, trace) = inbox.recv_traced().await?.unwrap();
            let n = trace
                .instrument(async {
                    tokio::task::yield_now().await;
                    msg.into_body()
                })
                .await;
            inbox.close();
            inbox.close();
            assert!(inbox.recv().await?.is_none());
            Ok(n)
        })?;
        Ok((inbox, task))
    })
    .await;
    bus.send(&IN, 7).await.unwrap();
    assert!(matches!(
        inbox.recv().await,
        Err(VertxError::ContextMismatch)
    ));
    let mut inbox = vx
        .spawn(async move {
            assert!(matches!(
                inbox.recv().await,
                Err(VertxError::ContextMismatch)
            ));
            Ok(inbox)
        })
        .unwrap()
        .await
        .unwrap();
    assert!(matches!(
        inbox.recv_traced().await,
        Err(VertxError::ContextMismatch)
    ));
    assert!(give.send(inbox).is_ok());
    assert_eq!(task.await.unwrap(), 7);
    assert!(matches!(
        bus.send(&IN, 9).await,
        Err(VertxError::NoConsumer(_))
    ));
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn worker_can_handoff_to_a_managed_task_and_stop_a_pending_recv(runtime: VertxRuntime) {
    const ECHO: RequestAddress<u32, u32> = RequestAddress::new("echo");
    let (send, done) = oneshot::channel();
    let vx = runtime.vertx();
    let group = vx
        .deploy_worker(worker(move |v| async move {
            let bus = v.event_bus();
            let mut inbox = bus.serve(&ECHO)?;
            v.spawn(async move {
                let msg = inbox.recv().await?.unwrap();
                assert!(matches!(
                    bus.request(&ECHO, 2).await,
                    Err(VertxError::WouldDeadlock)
                ));
                let n = *msg.body();
                msg.reply(n)?;
                assert!(inbox.recv().await?.is_none());
                send.send(()).unwrap();
                Ok(())
            })?;
            Ok(())
        }))
        .await
        .unwrap();
    assert_eq!(vx.event_bus().request(&ECHO, 1).await.unwrap(), 1);
    group.stop().await.unwrap();
    done.await.unwrap();
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn stop_drains_a_retained_mailbox_and_wakes_senders_and_requesters(runtime: VertxRuntime) {
    const M: MessageAddress<Arc<()>> = MessageAddress::new("m");
    const Q: RequestAddress<(), ()> = RequestAddress::new("q");
    let vx = runtime.vertx();
    let bus = vx.event_bus();
    let (owner, retained) = start_local(vx, |v| async move {
        let bus = v.event_bus();
        Ok((bus.subscribe_with(&M, 1)?, bus.serve_with(&Q, 1)?))
    })
    .await;
    let item = Arc::new(());
    bus.send(&M, item.clone()).await.unwrap();
    let mut waiting = Box::pin(bus.send(&M, Arc::new(())));
    let mut request = Box::pin(bus.request(&Q, ()));
    assert!(futures::poll!(&mut waiting).is_pending());
    assert!(futures::poll!(&mut request).is_pending());
    assert_eq!(vx.diagnostics().waiting_senders, 1);
    assert_eq!(vx.diagnostics().queued_messages, 2);
    owner.stop().await.unwrap();
    assert_eq!(Arc::strong_count(&item), 1);
    assert!(matches!(waiting.await, Err(VertxError::ChannelClosed(_))));
    assert!(matches!(request.await, Err(VertxError::ReplyClosed)));
    assert_eq!(vx.diagnostics().active_consumers, 0);
    drop(retained);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn immediate_delivery_preserves_values_and_does_not_reroute(runtime: VertxRuntime) {
    #[derive(Debug)]
    struct Value(u8);
    const M: MessageAddress<Value> = MessageAddress::new("m");
    let vx = runtime.vertx();
    let bus = vx.event_bus();
    assert!(matches!(
        bus.try_send(&M, Value(1)),
        Err(TrySendError::NoConsumer(Value(1)))
    ));
    let (_, (a, b)) = start_local(vx, |v| async move {
        let bus = v.event_bus();
        Ok((bus.subscribe_with(&M, 1)?, bus.subscribe_with(&M, 2)?))
    })
    .await;
    assert!(matches!(
        bus.try_send(&MessageAddress::new("m"), 9u32),
        Err(TrySendError::TypeMismatch(9))
    ));
    bus.try_send(&M, Value(2)).unwrap();
    bus.try_send(&M, Value(3)).unwrap();
    let err = bus.try_send(&M, Value(4)).unwrap_err();
    assert!(matches!(err, TrySendError::Full(_)));
    assert_eq!(err.into_inner().0, 4);
    assert_eq!(vx.diagnostics().rejected_try_sends, 3);
    bus.try_send(&M, Value(5)).unwrap();
    drop((a, b));
    assert_eq!(vx.diagnostics().queued_messages, 0);
    runtime.close().await.unwrap();
    assert!(matches!(
        bus.try_send(&M, Value(6)),
        Err(TrySendError::Closed(Value(6)))
    ));
}

#[rstest]
#[case::serial(1)]
#[case::overlap(2)]
#[tokio::test]
async fn only_a_serial_request_to_the_same_handler_is_rejected(
    runtime: VertxRuntime,
    #[case] limit: usize,
) {
    const ASK: RequestAddress<bool, u8> = RequestAddress::new("ask");
    const OTHER: RequestAddress<(), u8> = RequestAddress::new("other");
    let vx = runtime.vertx();
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let (_, sub) = start_local(vx, move |v| async move {
        let bus = v.event_bus();
        let state = Rc::new(42);
        bus.respond_local(&OTHER, move |_| {
            let state = state.clone();
            async move { *state }
        })?;
        let handler = move |outer: bool| {
            let bus = v.event_bus();
            seen.fetch_add(1, Ordering::Relaxed);
            async move {
                if !outer {
                    return 1;
                }
                let options = RequestOptions::new().with_timeout(Duration::from_secs(1));
                match bus.request_with(&ASK, false, options).await {
                    Err(VertxError::WouldDeadlock) => bus.request(&OTHER, ()).await.unwrap(),
                    Ok(n) => n,
                    Err(e) => panic!("unexpected request error {e}"),
                }
            }
        };
        if limit == 1 {
            bus.respond(&ASK, handler)
        } else {
            bus.respond_with(
                &ASK,
                ConsumerOptions::new().with_max_in_flight(limit),
                handler,
            )
        }
    })
    .await;
    let reply = vx.event_bus().request(&ASK, true).await.unwrap();
    assert_eq!(reply, if limit == 1 { 42 } else { 1 });
    sub.unregister().await.unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), limit);
    assert_eq!(vx.diagnostics().late_replies, 0);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn automatic_late_reply_is_observable_and_domain_errors_reach_the_caller(
    runtime: VertxRuntime,
) {
    const ASK: RequestAddress<bool, Result<(), u8>> = RequestAddress::new("auto");
    let (tx, mut errors) = mpsc::unbounded_channel();
    runtime
        .set_exception_handler(move |e| tx.send(e.clone()).unwrap())
        .unwrap();
    let vx = runtime.vertx();
    let bus = vx.event_bus();
    let (entered, ready) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    let (_, sub) = start_local(vx, move |v| async move {
        let mut barrier = Some((entered, gate));
        v.event_bus().respond(&ASK, move |pause| {
            let barrier = barrier.take();
            async move {
                if pause {
                    let (entered, gate) = barrier.unwrap();
                    entered.send(()).unwrap();
                    gate.await.unwrap();
                    Ok(())
                } else {
                    Err(42)
                }
            }
        })
    })
    .await;
    let mut first = Box::pin(bus.request(&ASK, true));
    assert!(futures::poll!(&mut first).is_pending());
    ready.await.unwrap();
    assert_eq!(vx.diagnostics().in_flight_messages, 1);
    drop(first);
    release.send(()).unwrap();
    assert_eq!(bus.request(&ASK, false).await.unwrap(), Err(42));
    sub.unregister().await.unwrap();
    let snapshot = vx.diagnostics();
    assert_eq!(snapshot.in_flight_messages, 0);
    assert_eq!(snapshot.late_replies, 1);
    assert_eq!(snapshot.automatic_reply_failures, 1);
    runtime.close().await.unwrap();
    assert!(errors.try_recv().is_err());
}

// Keep send() inside the wake callback after it has published the value. The
// sender is external, so only the mailbox can keep deployment cleanup open.
#[rstest]
#[tokio::test]
async fn stop_joins_the_last_committed_send_even_with_a_retained_receiver(runtime: VertxRuntime) {
    if !super::support::in_test_subprocess(
        "receiver::stop_joins_the_last_committed_send_even_with_a_retained_receiver",
    ) {
        return;
    }
    use std::{
        sync::Mutex,
        task::{Context, Wake, Waker},
    };
    struct Pause {
        entered: Mutex<Option<oneshot::Sender<()>>>,
        release: Mutex<Option<oneshot::Receiver<()>>>,
    }
    impl Wake for Pause {
        fn wake(self: Arc<Self>) {
            if let Some(entered) = self.entered.lock().unwrap().take() {
                entered.send(()).unwrap();
                let _ = self.release.lock().unwrap().take().unwrap().blocking_recv();
            }
        }
    }
    const IN: MessageAddress<Arc<()>> = MessageAddress::new("pause");
    let (entered, ready) = oneshot::channel();
    let (resume, release) = oneshot::channel();
    let vx = runtime.vertx();
    let (owner, retained) = start_local(vx, move |v| async move {
        let mut inbox = v.event_bus().subscribe(&IN)?;
        let waker = Waker::from(Arc::new(Pause {
            entered: Mutex::new(Some(entered)),
            release: Mutex::new(Some(release)),
        }));
        assert!(
            std::pin::pin!(inbox.recv())
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        Ok(inbox)
    })
    .await;
    let item = Arc::new(());
    let msg = item.clone();
    let bus = vx.event_bus();
    let sender = std::thread::spawn(move || bus.try_send(&IN, msg).unwrap());
    tokio::time::timeout(Duration::from_secs(2), ready)
        .await
        .unwrap()
        .unwrap();
    let mut stop = std::pin::pin!(owner.stop());
    tokio::time::timeout(Duration::from_secs(2), async {
        while vx.diagnostics().active_consumers != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let finished_early = tokio::time::timeout(Duration::from_millis(30), &mut stop)
        .await
        .is_ok();
    resume.send(()).unwrap();
    sender.join().unwrap();
    assert!(
        !finished_early,
        "stop returned before the queued value could be dropped"
    );
    stop.await.unwrap();
    assert_eq!(Arc::strong_count(&item), 1);
    drop(retained);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn a_buffered_destructor_panic_does_not_interrupt_scope_cleanup(runtime: VertxRuntime) {
    struct Payload;
    impl Drop for Payload {
        fn drop(&mut self) {
            panic!("discarded payload");
        }
    }
    const INPUT: MessageAddress<Payload> = MessageAddress::new("drop.payload");
    let vx = runtime.vertx();
    let (owner, inbox) = start_local(vx, |v| async move { v.event_bus().subscribe(&INPUT) }).await;
    vx.event_bus().send(&INPUT, Payload).await.unwrap();
    owner.stop().await.unwrap();
    assert_eq!(vx.diagnostics().active_consumers, 0);
    drop(inbox);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn cached_and_prebound_routes_share_round_robin_and_observe_rebinding(runtime: VertxRuntime) {
    use super::support::observe_on_instance;
    use vertx_rs::eventbus::DeliveryOptions;
    const ADDRESS: MessageAddress<usize> = MessageAddress::new("binding");
    let vx = runtime.vertx();
    assert!(runtime.take_message_traces().is_none());
    let bus = vx.event_bus();
    let early = {
        let name = String::from(ADDRESS.address());
        bus.sender(&MessageAddress::<usize>::new(&name))
    };
    assert!(matches!(
        early.try_send(0),
        Err(TrySendError::NoConsumer(0))
    ));
    let (first, mut a) = observe_on_instance(vx, bus.consumer(&ADDRESS).unwrap(), None).await;
    let sender = bus.sender(&ADDRESS);
    early.send(1).await.unwrap();
    bus.send(&ADDRESS, 2).await.unwrap();
    assert_eq!(a.recv().await.unwrap().into_body(), 1);
    assert_eq!(a.recv().await.unwrap().into_body(), 2);
    let (second, mut b) = observe_on_instance(vx, bus.consumer(&ADDRESS).unwrap(), None).await;
    sender
        .clone()
        .send_with(3, DeliveryOptions::new().header("tag", "first"))
        .await
        .unwrap();
    bus.try_send(&ADDRESS, 4).unwrap();
    early.try_send(5).unwrap();
    sender.send(6).await.unwrap();
    let first_msg = a.recv().await.unwrap();
    assert_eq!(*first_msg.body(), 3);
    assert_eq!(first_msg.headers().get("tag"), Some("first"));
    assert_eq!(a.recv().await.unwrap().into_body(), 5);
    assert_eq!(b.recv().await.unwrap().into_body(), 4);
    assert_eq!(b.recv().await.unwrap().into_body(), 6);
    first.unregister().await.unwrap();
    sender.send(7).await.unwrap();
    assert_eq!(b.recv().await.unwrap().into_body(), 7);
    second.unregister().await.unwrap();
    let other = MessageAddress::<String>::new(ADDRESS.address());
    let (different, _) = observe_on_instance(vx, bus.consumer(&other).unwrap(), None).await;
    assert!(matches!(
        sender.try_send(8),
        Err(TrySendError::TypeMismatch(8))
    ));
    different.unregister().await.unwrap();
    let (_, mut rebound) = observe_on_instance(vx, bus.consumer(&ADDRESS).unwrap(), None).await;
    sender.send(9).await.unwrap();
    assert_eq!(rebound.recv().await.unwrap().into_body(), 9);
    runtime.close().await.unwrap();
    assert!(matches!(sender.try_send(10), Err(TrySendError::Closed(10))));
}

#[rstest]
#[tokio::test]
async fn changing_routes_during_backpressure_never_retargets_a_selected_send(
    runtime: VertxRuntime,
) {
    const A: MessageAddress<u32> = MessageAddress::new("stable-target");
    let vx = runtime.vertx();
    let bus = vx.event_bus();
    let (_, inbox) = start_local(vx, |v| async move { v.event_bus().subscribe_with(&A, 1) }).await;
    let bound = bus.sender(&A);
    bus.send(&A, 1).await.unwrap();
    let mut blocked = std::pin::pin!(bound.send(2));
    assert!(futures::poll!(&mut blocked).is_pending());
    let (_, retained) =
        start_local(vx, |v| async move { v.event_bus().subscribe_with(&A, 1) }).await;
    drop(inbox);
    assert!(matches!(blocked.await, Err(VertxError::ChannelClosed(_))));
    assert_eq!(vx.diagnostics().waiting_senders, 0);
    bound.try_send(3).unwrap();
    drop(retained);
    runtime.close().await.unwrap();
}
