use crate::support::{call_on_context, local, observe_on_instance, vertx, worker};
use rstest::rstest;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc, oneshot};
use vertx_rs::diagnostics::ExecutionInfo;
use vertx_rs::eventbus::{
    ConsumerOptions, Message, MessageAddress, PublishReport, RequestAddress, Subscription,
};
use vertx_rs::{Vertx, VertxError};

#[rstest]
#[tokio::test]
async fn a_consumer_is_routable_only_after_its_handler_starts(vertx: Vertx) {
    const DROP: MessageAddress<()> = MessageAddress::new("drop");
    let event_bus = vertx.event_bus();
    let consumer = call_on_context(&vertx, |ctx| ctx.vertx().event_bus().consumer(&DROP))
        .await
        .unwrap();
    assert_eq!(vertx.diagnostics_snapshot().active_consumers, 0);
    assert!(matches!(
        event_bus.send(&DROP, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    assert_eq!(
        event_bus.publish(&DROP, ()).unwrap(),
        PublishReport::default()
    );
    assert!(matches!(
        consumer.register(|_| Ok(())),
        Err(VertxError::ContextMismatch)
    ));
    assert_eq!(vertx.diagnostics_snapshot().active_consumers, 0);
    let (task, mut observed) = observe_on_instance(&vertx, &DROP, Default::default(), None).await;
    event_bus.send(&DROP, ()).await.unwrap();
    observed.recv().await.unwrap();
    task.unsubscribe().await.unwrap();
    assert_eq!(vertx.diagnostics_snapshot().active_consumers, 0);
    assert!(matches!(
        event_bus.send(&DROP, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn local_callback_can_start_its_own_unregister(vertx: Vertx) {
    const SELF: MessageAddress<()> = MessageAddress::new("self-unregister");
    let (own, handle) = oneshot::channel::<Subscription>();
    let (finished, mut dropped) = oneshot::channel();
    let (subscription, same_context_waiter) = call_on_context(&vertx, move |ctx| {
        let execution = ExecutionInfo::current().unwrap();
        let thread = std::thread::current().id();
        let local = Rc::new(());
        let on_drop = std::mem::DropGuard::new(local, move |_| {
            assert_eq!(ExecutionInfo::current(), Some(execution));
            assert_eq!(std::thread::current().id(), thread);
            finished.send(()).unwrap();
        });
        let mut pending = Some((handle, on_drop));
        let subscription = ctx
            .vertx()
            .event_bus()
            .consumer(&SELF)?
            .register_local(move |_| {
                let (handle, on_drop) = pending.take().expect("exactly one callback");
                async move {
                    let _on_drop = on_drop;
                    let subscription = handle.await.unwrap();
                    assert!(matches!(
                        subscription.unsubscribe().await,
                        Err(VertxError::WouldDeadlock)
                    ));
                    subscription.begin_unsubscribe();
                    Ok(())
                }
            })?;
        let waiter = ctx.spawn(subscription.wait_closed())?;
        Ok((subscription, waiter))
    })
    .await
    .unwrap();
    assert!(own.send(subscription.clone()).is_ok());
    let event_bus = vertx.event_bus();
    event_bus.send(&SELF, ()).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), same_context_waiter)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    subscription.wait_closed().await.unwrap();
    dropped.try_recv().unwrap();
    assert!(matches!(
        event_bus.send(&SELF, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn serial_handler_keeps_the_same_future_across_wakes(vertx: Vertx) {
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
    vertx
        .deploy(local(move |ctx| async move {
            ctx.vertx()
                .event_bus()
                .consumer(&WORK)?
                .max_concurrency(1)
                .register_local(move |request| {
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
            vertx.event_bus().request(&WORK, pending).await.unwrap(),
            pending + 1
        );
    }
    vertx.close().await.unwrap();
    assert_eq!(drops.load(Ordering::Relaxed), 3);
}

#[rstest]
#[tokio::test]
async fn serial_handler_finishes_before_dequeueing_the_next(vertx: Vertx) {
    const WORK: RequestAddress<u8, u8> = RequestAddress::new("serial-work");
    const CHECK: RequestAddress<(), ()> = RequestAddress::new("in-flight-check");
    let (entered, mut started) = mpsc::unbounded_channel();
    let gate = Arc::new(Semaphore::new(0));
    let handler_gate = gate.clone();
    vertx
        .deploy(local(move |ctx| async move {
            let consumer = ctx
                .vertx()
                .event_bus()
                .consumer(&WORK)?
                .queue_capacity(1)
                .max_concurrency(1);
            let context_id = ExecutionInfo::current().unwrap().context_id;
            let thread = std::thread::current().id();
            consumer.register(move |request| {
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
            ctx.vertx()
                .event_bus()
                .consumer(&CHECK)?
                .register(move |request| {
                    assert_eq!(ExecutionInfo::current().unwrap().context_id, context_id);
                    request.reply(())
                })?;
            Ok(())
        }))
        .await
        .unwrap();
    let event_bus = vertx.event_bus();
    let first_bus = event_bus.clone();
    let first = tokio::spawn(async move { first_bus.request(&WORK, 1).await });
    assert_eq!(started.recv().await.unwrap(), 1);
    let next = event_bus.request(&WORK, 2);
    tokio::pin!(next);
    assert!(futures::poll!(&mut next).is_pending());
    event_bus.request(&CHECK, ()).await.unwrap();
    assert_eq!(vertx.diagnostics_snapshot().queued_messages, 1);
    assert!(matches!(
        started.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    gate.add_permits(1);
    assert_eq!(first.await.unwrap().unwrap(), 1);
    assert_eq!(started.recv().await.unwrap(), 2);
    gate.add_permits(1);
    assert_eq!(next.await.unwrap(), 2);
    assert_eq!(vertx.diagnostics_snapshot().queued_messages, 0);
    vertx.close().await.unwrap();
}

#[rstest]
#[case::zero_capacity(ConsumerOptions::new().with_queue_capacity(0))]
#[case::above_semaphore_limit(ConsumerOptions::new().with_queue_capacity(usize::MAX))]
#[case::zero_in_flight_limit(ConsumerOptions::new().with_max_concurrency(0))]
#[tokio::test]
async fn invalid_consumer_options_are_rejected(#[case] options: ConsumerOptions, vertx: Vertx) {
    const INVALID: MessageAddress<()> = MessageAddress::new("invalid");
    assert!(matches!(
        call_on_context(&vertx, move |ctx| ctx
            .vertx()
            .event_bus()
            .consumer(&INVALID)?
            .options(options)
            .register(|_| Ok(())))
        .await,
        Err(VertxError::InvalidOptions(_))
    ));
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn default_handlers_keep_starting_and_report_backlog_on_one_event_loop() {
    use crate::support::TraceOutput;
    use tracing::instrument::WithSubscriber;

    const WORK: MessageAddress<usize> = MessageAddress::new("slow-downstream");
    const COUNT: usize = 513;
    let vertx = Vertx::builder().event_loop_threads(1).build().unwrap();
    let output = TraceOutput::default();
    let gate = Arc::new(Semaphore::new(0));
    let waiting = gate.clone();
    let (entered, mut started) = mpsc::unbounded_channel();
    vertx
        .deploy(local(move |ctx| async move {
            let thread = std::thread::current().id();
            ctx.vertx()
                .event_bus()
                .consumer(&WORK)?
                .queue_capacity(1)
                .register(move |message| {
                    let gate = waiting.clone();
                    let entered = entered.clone();
                    async move {
                        assert_eq!(std::thread::current().id(), thread);
                        entered.send(message.into_body()).unwrap();
                        gate.acquire().await.unwrap().forget();
                        Ok(())
                    }
                })?;
            Ok(())
        }))
        .with_subscriber(output.dispatch())
        .await
        .unwrap();

    let bus = vertx.event_bus();
    tokio::time::timeout(Duration::from_secs(5), async {
        for index in 0..COUNT {
            bus.send(&WORK, index).await.unwrap();
            assert_eq!(started.recv().await, Some(index));
        }
    })
    .await
    .unwrap();
    assert_eq!(vertx.diagnostics_snapshot().active_message_handlers, COUNT);
    let logs = output.text();
    assert_eq!(logs.matches("EventBus handler backlog").count(), 2);
    for threshold in [256, 512] {
        assert!(
            logs.lines()
                .any(|line| line.contains("address=slow-downstream")
                    && line.contains(&format!("in_flight={threshold}")))
        );
    }
    gate.add_permits(COUNT);
    vertx.close().await.unwrap();
    assert_eq!(vertx.diagnostics_snapshot().active_message_handlers, 0);
}

#[rstest]
#[tokio::test]
async fn handlers_overlap_until_the_in_flight_limit(vertx: Vertx) {
    const WORK: RequestAddress<u8, u8> = RequestAddress::new("overlapping-work");
    let (report, mut started) = mpsc::unbounded_channel();
    let (release_first, first_gate) = oneshot::channel();
    let (release_second, second_gate) = oneshot::channel();
    let subscription = call_on_context(&vertx, move |ctx| {
        let mut first_gate = Some(first_gate);
        let mut second_gate = Some(second_gate);
        ctx.vertx()
            .event_bus()
            .consumer(&WORK)?
            .queue_capacity(1)
            .max_concurrency(2)
            .register(move |request| {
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

    let event_bus = vertx.event_bus();
    let first_bus = event_bus.clone();
    let first = tokio::spawn(async move { first_bus.request(&WORK, 1).await });
    let timeout = Duration::from_secs(2);
    assert_eq!(
        tokio::time::timeout(timeout, started.recv()).await.unwrap(),
        Some(1)
    );
    assert_eq!(
        tokio::time::timeout(timeout, event_bus.request(&WORK, 2))
            .await
            .unwrap()
            .unwrap(),
        2
    );
    assert_eq!(started.recv().await, Some(2));
    assert!(!first.is_finished());

    let mut third = Box::pin(event_bus.request(&WORK, 3));
    assert!(futures::poll!(third.as_mut()).is_pending());
    let mut fourth = Box::pin(event_bus.request(&WORK, 4));
    assert!(futures::poll!(fourth.as_mut()).is_pending());
    let diagnostics = vertx.diagnostics_snapshot();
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
    let mut closed = Box::pin(subscription.unsubscribe());
    assert!(futures::poll!(closed.as_mut()).is_pending());
    release_first.send(()).unwrap();
    assert_eq!(first.await.unwrap().unwrap(), 1);
    closed.await.unwrap();
    vertx.close().await.unwrap();
}

#[rstest]
#[case::sync(true, 1, false)]
#[case::serial(false, 1, false)]
#[case::concurrent(false, 4, false)]
#[case::unsubscribe(true, 1, true)]
#[tokio::test]
async fn busy_worker_subscription_shares_the_context(
    #[case] immediate: bool,
    #[case] limit: usize,
    #[case] unregister: bool,
) {
    const ADDRESS: MessageAddress<usize> = MessageAddress::new("always-ready");
    const TOTAL: usize = 10_000;
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let deploy = vertx.deploy_worker(worker(move |ctx| async move {
        let count = Arc::new(AtomicUsize::new(0));
        let processed = count.clone();
        let sender = ctx.vertx().event_bus().sender(&ADDRESS);
        let (done, finished) = oneshot::channel();
        let mut done = Some(done);
        let mut consume = move |message: Message<usize>| {
            let index = message.into_body();
            assert_eq!(processed.fetch_add(1, Ordering::Relaxed), index);
            if index + 1 == TOTAL {
                done.take().unwrap().send(()).unwrap();
            } else {
                sender.try_send(index + 1).unwrap();
            }
            Ok(())
        };
        let consumer = ctx
            .vertx()
            .event_bus()
            .consumer(&ADDRESS)?
            .max_concurrency(limit);
        let subscription = if immediate {
            consumer.register(consume)?
        } else {
            consumer.register(move |m| std::future::ready(consume(m)))?
        };
        ctx.vertx().event_bus().try_send(&ADDRESS, 0).unwrap();
        // Both tasks are queued before the first callback. Only a yield in
        // the subscription can let this heartbeat run before the last message.
        let progress = count.clone();
        let heartbeat = ctx.spawn(async move {
            let first = progress.load(Ordering::Relaxed);
            tokio::task::yield_now().await;
            let second = progress.load(Ordering::Relaxed);
            if unregister {
                subscription.unsubscribe().await.unwrap();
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
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn queued_close_cancels_a_busy_worker_subscription() {
    const ADDRESS: MessageAddress<usize> = MessageAddress::new("busy-close");
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .shutdown_options(
            vertx_rs::runtime::ShutdownOptions::default().with_task_drain_timeout(Duration::ZERO),
        )
        .build()
        .unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let processed = count.clone();
    let mut owner = Some(vertx.clone());
    vertx
        .deploy_worker(worker(move |ctx| async move {
            let context_handle = ctx.handle();
            let sender = ctx.vertx().event_bus().sender(&ADDRESS);
            ctx.vertx()
                .event_bus()
                .consumer(&ADDRESS)?
                .register(move |message| {
                    if let Some(vertx) = owner.take() {
                        context_handle.spawn(async move { vertx.begin_close().unwrap() })?;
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
    vertx.event_bus().send(&ADDRESS, 0).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), vertx.wait_closed())
        .await
        .unwrap()
        .unwrap();
    assert!((1..=64).contains(&count.load(Ordering::Relaxed)));
    assert_eq!(vertx.diagnostics_snapshot().active_consumers, 0);
    assert_eq!(vertx.diagnostics_snapshot().active_tasks, 0);
}

#[rstest]
#[tokio::test]
async fn request_builder_checks_only_final_settings_before_activation(vertx: Vertx) {
    const ADDRESS: RequestAddress<u8, u8> = RequestAddress::new("builder.options");
    let subscription = call_on_context(&vertx, |ctx| {
        let event_bus = ctx.vertx().event_bus();
        let invalid = ConsumerOptions::default().with_queue_capacity(0);
        let rejected = event_bus
            .consumer(&ADDRESS)?
            .queue_capacity(4)
            .options(invalid.clone())
            .register(|request| request.reply(0));
        assert!(matches!(rejected, Err(VertxError::InvalidOptions(_))));
        let builder = event_bus
            .consumer(&ADDRESS)?
            .options(invalid)
            .queue_capacity(1)
            .max_concurrency(2);
        assert_eq!(ctx.vertx().diagnostics_snapshot().active_consumers, 0);
        builder.register(|request| async move {
            let doubled = request.body() * 2;
            request.reply(doubled)
        })
    })
    .await
    .unwrap();
    assert_eq!(vertx.event_bus().request(&ADDRESS, 21).await.unwrap(), 42);
    subscription.unsubscribe().await.unwrap();
    vertx.close().await.unwrap();
}
