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
use tokio::sync::oneshot;
use vertx_rs::{
    VertxError, VertxRuntime,
    eventbus::MessageAddress,
    eventbus::RequestAddress,
    eventbus::{Message, Receiver, RequestOptions, TrySendError},
};

#[rstest]
#[tokio::test]
async fn only_the_registering_context_can_poll_and_cancelled_recv_preserves_messages(
    runtime: VertxRuntime,
) {
    const IN: MessageAddress<u32> = MessageAddress::new("in");
    let vertx = runtime.vertx();
    let event_bus = vertx.event_bus();
    assert!(matches!(
        vertx_rs::EventLoopContext::try_current(),
        Err(VertxError::ContextMismatch)
    ));
    let (give, rx) = oneshot::channel();
    let (_, (mut inbox, task)) = start_local(vertx, move |ctx| async move {
        assert!(matches!(
            ctx.vertx().event_bus().subscribe_with_capacity(&IN, 0),
            Err(VertxError::InvalidOptions(_))
        ));
        let mut inbox = ctx.vertx().event_bus().subscribe(&IN)?;
        tokio::select! { biased;
            _ = inbox.recv() => panic!("empty inbox"),
            _ = std::future::ready(()) => {}
        }
        let task = ctx.spawn(async move {
            let mut inbox: Receiver<Message<u32>> = rx.await.unwrap();
            let (message, trace) = inbox.recv_traced().await?.unwrap();
            let n = trace
                .instrument(async {
                    tokio::task::yield_now().await;
                    message.into_body()
                })
                .await;
            inbox.close();
            inbox.close();
            assert!(inbox.recv().await?.is_none());
            Ok::<_, VertxError>(n)
        })?;
        Ok((inbox, task))
    })
    .await;
    event_bus.send(&IN, 7).await.unwrap();
    assert!(matches!(
        inbox.recv().await,
        Err(VertxError::ContextMismatch)
    ));
    let mut inbox = vertx
        .spawn(async move {
            assert!(matches!(
                inbox.recv().await,
                Err(VertxError::ContextMismatch)
            ));
            inbox
        })
        .unwrap()
        .await
        .unwrap();
    assert!(matches!(
        inbox.recv_traced().await,
        Err(VertxError::ContextMismatch)
    ));
    assert!(give.send(inbox).is_ok());
    assert_eq!(task.await.unwrap().unwrap(), 7);
    assert!(matches!(
        event_bus.send(&IN, 9).await,
        Err(VertxError::NoConsumer(_))
    ));
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn worker_can_handoff_to_a_managed_task_and_stop_a_pending_recv(runtime: VertxRuntime) {
    const ECHO: RequestAddress<u32, u32> = RequestAddress::new("echo");
    let (send, done) = oneshot::channel();
    let vertx = runtime.vertx();
    let deployment = vertx
        .deploy_worker(worker(move |ctx| async move {
            let event_bus = ctx.vertx().event_bus();
            let mut inbox = ctx.vertx().event_bus().subscribe_requests(&ECHO)?;
            ctx.spawn(async move {
                let request = inbox.recv().await?.unwrap();
                assert!(matches!(
                    event_bus.request(&ECHO, 2).await,
                    Err(VertxError::WouldDeadlock)
                ));
                let n = *request.body();
                request.reply(n)?;
                assert!(inbox.recv().await?.is_none());
                send.send(()).unwrap();
                Ok::<_, VertxError>(())
            })?;
            Ok(())
        }))
        .await
        .unwrap();
    assert_eq!(vertx.event_bus().request(&ECHO, 1).await.unwrap(), 1);
    deployment.stop().await.unwrap();
    done.await.unwrap();
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn stop_drains_a_retained_mailbox_and_wakes_senders_and_requesters(runtime: VertxRuntime) {
    const M: MessageAddress<Arc<()>> = MessageAddress::new("m");
    const Q: RequestAddress<(), ()> = RequestAddress::new("q");
    let vertx = runtime.vertx();
    let event_bus = vertx.event_bus();
    let (owner, retained) = start_local(vertx, |ctx| async move {
        Ok((
            ctx.vertx().event_bus().subscribe_with_capacity(&M, 1)?,
            ctx.vertx()
                .event_bus()
                .subscribe_requests_with_capacity(&Q, 1)?,
        ))
    })
    .await;
    let item = Arc::new(());
    event_bus.send(&M, item.clone()).await.unwrap();
    let mut waiting = Box::pin(event_bus.send(&M, Arc::new(())));
    let mut request = Box::pin(event_bus.request(&Q, ()));
    assert!(futures::poll!(&mut waiting).is_pending());
    assert!(futures::poll!(&mut request).is_pending());
    assert_eq!(vertx.diagnostics_snapshot().waiting_senders, 1);
    assert_eq!(vertx.diagnostics_snapshot().queued_messages, 2);
    owner.stop().await.unwrap();
    assert_eq!(Arc::strong_count(&item), 1);
    assert!(matches!(waiting.await, Err(VertxError::ChannelClosed(_))));
    assert!(matches!(request.await, Err(VertxError::ReplyClosed)));
    assert_eq!(vertx.diagnostics_snapshot().active_consumers, 0);
    drop(retained);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn immediate_delivery_preserves_values_and_does_not_reroute(runtime: VertxRuntime) {
    #[derive(Debug)]
    struct Value(u8);
    const M: MessageAddress<Value> = MessageAddress::new("m");
    let vertx = runtime.vertx();
    let event_bus = vertx.event_bus();
    assert!(matches!(
        event_bus.try_send(&M, Value(1)),
        Err(TrySendError::NoConsumer(Value(1)))
    ));
    let (_, (a, b)) = start_local(vertx, |ctx| async move {
        Ok((
            ctx.vertx().event_bus().subscribe_with_capacity(&M, 1)?,
            ctx.vertx().event_bus().subscribe_with_capacity(&M, 2)?,
        ))
    })
    .await;
    assert!(matches!(
        event_bus.try_send(&MessageAddress::new("m"), 9u32),
        Err(TrySendError::TypeMismatch(9))
    ));
    event_bus.try_send(&M, Value(2)).unwrap();
    event_bus.try_send(&M, Value(3)).unwrap();
    let err = event_bus.try_send(&M, Value(4)).unwrap_err();
    assert!(matches!(err, TrySendError::Full(_)));
    assert_eq!(err.into_inner().0, 4);
    assert_eq!(vertx.diagnostics_snapshot().rejected_try_sends, 3);
    event_bus.try_send(&M, Value(5)).unwrap();
    drop((a, b));
    assert_eq!(vertx.diagnostics_snapshot().queued_messages, 0);
    runtime.close().await.unwrap();
    assert!(matches!(
        event_bus.try_send(&M, Value(6)),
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
    let vertx = runtime.vertx();
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let (_, subscription) = start_local(vertx, move |ctx| async move {
        let event_bus = ctx.vertx().event_bus();
        let state = Rc::new(42);
        ctx.vertx().event_bus().respond_local(&OTHER, move |_| {
            let state = state.clone();
            async move { *state }
        })?;
        let handler = move |outer: bool| {
            let event_bus = event_bus.clone();
            seen.fetch_add(1, Ordering::Relaxed);
            async move {
                if !outer {
                    return 1;
                }
                let options = RequestOptions::new().with_timeout(Duration::from_secs(1));
                match event_bus.request_with_options(&ASK, false, options).await {
                    Err(VertxError::WouldDeadlock) => event_bus.request(&OTHER, ()).await.unwrap(),
                    Ok(n) => n,
                    Err(e) => panic!("unexpected request error {e}"),
                }
            }
        };
        if limit == 1 {
            ctx.vertx().event_bus().respond(&ASK, handler)
        } else {
            ctx.vertx()
                .event_bus()
                .request_consumer(&ASK)?
                .max_concurrency(limit)
                .respond(handler)
        }
    })
    .await;
    let reply = vertx.event_bus().request(&ASK, true).await.unwrap();
    assert_eq!(reply, if limit == 1 { 42 } else { 1 });
    subscription.unsubscribe().await.unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), limit);
    assert_eq!(vertx.diagnostics_snapshot().late_replies, 0);
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn automatic_late_reply_is_observable_and_domain_errors_reach_the_caller() {
    let (runtime, mut errors) = super::support::reporting_runtime();
    const ASK: RequestAddress<bool, Result<(), u8>> = RequestAddress::new("auto");

    let vertx = runtime.vertx();
    let event_bus = vertx.event_bus();
    let (entered, ready) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    let (_, subscription) = start_local(vertx, move |ctx| async move {
        let mut barrier = Some((entered, gate));
        ctx.vertx().event_bus().respond(&ASK, move |pause| {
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
    let mut first = Box::pin(event_bus.request(&ASK, true));
    assert!(futures::poll!(&mut first).is_pending());
    ready.await.unwrap();
    assert_eq!(vertx.diagnostics_snapshot().active_message_handlers, 1);
    drop(first);
    release.send(()).unwrap();
    assert_eq!(event_bus.request(&ASK, false).await.unwrap(), Err(42));
    subscription.unsubscribe().await.unwrap();
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!(snapshot.active_message_handlers, 0);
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
    let vertx = runtime.vertx();
    let (owner, retained) = start_local(vertx, move |ctx| async move {
        let mut inbox = ctx.vertx().event_bus().subscribe(&IN)?;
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
    let message = item.clone();
    let event_bus = vertx.event_bus();
    let sender = std::thread::spawn(move || event_bus.try_send(&IN, message).unwrap());
    tokio::time::timeout(Duration::from_secs(2), ready)
        .await
        .unwrap()
        .unwrap();
    owner.begin_stop();
    let mut stop = std::pin::pin!(owner.wait_stopped());
    tokio::time::timeout(Duration::from_secs(2), async {
        while vertx.diagnostics_snapshot().active_consumers != 0 {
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
    let vertx = runtime.vertx();
    let (owner, inbox) = start_local(vertx, |ctx| async move {
        ctx.vertx().event_bus().subscribe(&INPUT)
    })
    .await;
    vertx.event_bus().send(&INPUT, Payload).await.unwrap();
    owner.stop().await.unwrap();
    assert_eq!(vertx.diagnostics_snapshot().active_consumers, 0);
    drop(inbox);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn cached_and_prebound_routes_share_round_robin_and_observe_rebinding(runtime: VertxRuntime) {
    use super::support::observe_on_instance;
    use vertx_rs::eventbus::DeliveryOptions;
    const ADDRESS: MessageAddress<usize> = MessageAddress::new("binding");
    let vertx = runtime.vertx();
    assert!(runtime.take_message_observer().is_none());
    let event_bus = vertx.event_bus();
    let early = {
        let name = String::from(ADDRESS.address());
        event_bus.sender(&MessageAddress::<usize>::new(&name))
    };
    assert!(matches!(
        early.try_send(0),
        Err(TrySendError::NoConsumer(0))
    ));
    let (first, mut a) = observe_on_instance(vertx, &ADDRESS, Default::default(), None).await;
    let sender = event_bus.sender(&ADDRESS);
    early.send(1).await.unwrap();
    event_bus.send(&ADDRESS, 2).await.unwrap();
    assert_eq!(a.recv().await.unwrap().into_body(), 1);
    assert_eq!(a.recv().await.unwrap().into_body(), 2);
    let (second, mut b) = observe_on_instance(vertx, &ADDRESS, Default::default(), None).await;
    sender
        .clone()
        .send_with_options(3, DeliveryOptions::new().with_header("tag", "first"))
        .await
        .unwrap();
    event_bus.try_send(&ADDRESS, 4).unwrap();
    early.try_send(5).unwrap();
    sender.send(6).await.unwrap();
    let first_message = a.recv().await.unwrap();
    assert_eq!(*first_message.body(), 3);
    assert_eq!(first_message.headers().get("tag"), Some("first"));
    assert_eq!(a.recv().await.unwrap().into_body(), 5);
    assert_eq!(b.recv().await.unwrap().into_body(), 4);
    assert_eq!(b.recv().await.unwrap().into_body(), 6);
    first.unsubscribe().await.unwrap();
    sender.send(7).await.unwrap();
    assert_eq!(b.recv().await.unwrap().into_body(), 7);
    second.unsubscribe().await.unwrap();
    let other = MessageAddress::<String>::new(ADDRESS.address());
    let (different, _) = observe_on_instance(vertx, &other, Default::default(), None).await;
    assert!(matches!(
        sender.try_send(8),
        Err(TrySendError::TypeMismatch(8))
    ));
    different.unsubscribe().await.unwrap();
    let (_, mut rebound) = observe_on_instance(vertx, &ADDRESS, Default::default(), None).await;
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
    let vertx = runtime.vertx();
    let event_bus = vertx.event_bus();
    let (_, inbox) = start_local(vertx, |ctx| async move {
        ctx.vertx().event_bus().subscribe_with_capacity(&A, 1)
    })
    .await;
    let bound = event_bus.sender(&A);
    event_bus.send(&A, 1).await.unwrap();
    let mut blocked = std::pin::pin!(bound.send(2));
    assert!(futures::poll!(&mut blocked).is_pending());
    let (_, retained) = start_local(vertx, |ctx| async move {
        ctx.vertx().event_bus().subscribe_with_capacity(&A, 1)
    })
    .await;
    drop(inbox);
    assert!(matches!(blocked.await, Err(VertxError::ChannelClosed(_))));
    assert_eq!(vertx.diagnostics_snapshot().waiting_senders, 0);
    bound.try_send(3).unwrap();
    drop(retained);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn stream_preserves_messages_across_context_mismatch_and_unregisters_on_drop(
    runtime: VertxRuntime,
) {
    use futures::StreamExt;
    const IN: MessageAddress<u32> = MessageAddress::new("stream");
    let vertx = runtime.vertx();
    let bus = vertx.event_bus();
    let (_, (receiver, owner)) = start_local(vertx, |ctx| async move {
        Ok((ctx.vertx().event_bus().subscribe(&IN)?, ctx.handle()))
    })
    .await;
    let mut stream = Box::pin(receiver.into_stream());
    bus.send(&IN, 42).await.unwrap();
    assert!(matches!(
        stream.next().await,
        Some(Err(VertxError::ContextMismatch))
    ));
    owner
        .spawn(async move {
            assert_eq!(stream.next().await.unwrap().unwrap().into_body(), 42);
            assert!(futures::poll!(stream.next()).is_pending());
        })
        .unwrap()
        .await
        .unwrap();
    assert!(matches!(
        bus.send(&IN, 0).await,
        Err(VertxError::NoConsumer(_))
    ));
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn closed_request_stream_stays_ended(runtime: VertxRuntime) {
    use futures::StreamExt;
    const JOB: RequestAddress<(), ()> = RequestAddress::new("job.stream");
    start_local(runtime.vertx(), |ctx| async move {
        let mut receiver = ctx.vertx().event_bus().subscribe_requests(&JOB)?;
        receiver.close();
        let mut stream = std::pin::pin!(receiver.into_stream());
        assert!(stream.next().await.is_none());
        assert!(stream.next().await.is_none());
        Ok(())
    })
    .await;
    runtime.close().await.unwrap();
}
