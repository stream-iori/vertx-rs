//! Type-safe request routing, backpressure and subscription lifecycle.

use super::support::{call_on_context, local, vx, worker};
use rstest::rstest;
use std::cell::Cell;
use std::future::{Future, poll_fn, ready};
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{
    ConsumerOptions, DeliveryOptions, MessageAddress, RequestAddress, RequestMessage,
    RequestOptions, Result, Vertx, VertxError,
};

#[rstest]
#[tokio::test]
async fn a_live_address_rejects_conflicting_protocols(vx: Vertx) {
    const LOOKUP: RequestAddress<u32, String> = RequestAddress::new("lookup");
    const WRONG_BODY: RequestAddress<u16, String> = RequestAddress::new("lookup");
    const WRONG_REPLY: RequestAddress<u32, bool> = RequestAddress::new("lookup");
    const MESSAGE: MessageAddress<u32> = MessageAddress::new("lookup");
    let bus = vx.event_bus();
    let address = LOOKUP.address();
    let subscription = bus.request_consumer(&LOOKUP).unwrap();
    assert_eq!(subscription.address(), address);
    assert!(matches!(
        bus.request(&LOOKUP, 1).await,
        Err(VertxError::NoConsumer(_))
    ));
    let subscription = call_on_context(&vx, move |vertx| {
        let task = subscription.handler(|request| request.reply("ok".to_owned()))?;
        let bus = vertx.event_bus();
        assert!(matches!(
            bus.request_consumer(&WRONG_BODY)?.handler(|_| Ok(())),
            Err(VertxError::TypeMismatch(_))
        ));
        assert!(matches!(
            bus.request_consumer(&WRONG_REPLY)?.handler(|_| Ok(())),
            Err(VertxError::TypeMismatch(_))
        ));
        assert!(matches!(
            bus.consumer(&MESSAGE)?.handler(|_| Ok(())),
            Err(VertxError::TypeMismatch(_))
        ));
        Ok(task)
    })
    .await
    .unwrap();
    assert!(matches!(
        bus.request(&WRONG_BODY, 1).await,
        Err(VertxError::TypeMismatch(_))
    ));
    assert!(matches!(
        bus.request(&WRONG_REPLY, 1).await,
        Err(VertxError::TypeMismatch(_))
    ));
    assert!(matches!(
        bus.send(&MESSAGE, 1).await,
        Err(VertxError::TypeMismatch(_))
    ));
    assert!(matches!(
        bus.publish(&MESSAGE, 1),
        Err(VertxError::TypeMismatch(_))
    ));
    assert_eq!(vx.diagnostics().active_consumers, 1);
    assert_eq!(vx.diagnostics().queued_messages, 0);

    subscription.unregister().await.unwrap();
    assert!(matches!(
        bus.request(&LOOKUP, 1).await,
        Err(VertxError::NoConsumer(_))
    ));
    let replacement = call_on_context(&vx, |vertx| {
        let bus = vertx.event_bus();
        let task = bus.consumer(&MESSAGE)?.handler(|_| Ok(()))?;
        assert!(matches!(
            bus.request_consumer(&LOOKUP)?.handler(|_| Ok(())),
            Err(VertxError::TypeMismatch(_))
        ));
        Ok(task)
    })
    .await
    .unwrap();
    assert!(matches!(
        bus.request(&LOOKUP, 1).await,
        Err(VertxError::TypeMismatch(_))
    ));
    replacement.unregister().await.unwrap();
    call_on_context(&vx, |vertx| {
        vertx
            .event_bus()
            .request_consumer(&WRONG_REPLY)?
            .handler(|request| request.reply(true))?;
        Ok(())
    })
    .await
    .unwrap();
    assert!(bus.request(&WRONG_REPLY, 1).await.unwrap());
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn request_and_reply_can_carry_send_only_bodies(vx: Vertx) {
    const COUNTER: RequestAddress<Cell<u32>, Cell<u32>> = RequestAddress::new("counter");
    call_on_context(&vx, |vertx| {
        vertx
            .event_bus()
            .request_consumer(&COUNTER)?
            .handler(|request| {
                let (body, _, reply) = request.into_parts();
                body.set(body.get() + 1);
                reply.reply(body)
            })?;
        Ok(())
    })
    .await
    .unwrap();

    let reply = vx
        .event_bus()
        .request(&COUNTER, Cell::new(41))
        .await
        .unwrap();
    assert_eq!(reply.into_inner(), 42);
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn request_consumer_owns_its_runtime_address(vx: Vertx) {
    let bus = vx.event_bus();
    let consumer = {
        let name = String::from("lookup.runtime");
        bus.request_consumer(&RequestAddress::<u32, String>::new(&name))
            .unwrap()
    };
    let name = String::from("lookup.runtime");
    assert_eq!(consumer.address(), name);
    let lookup = RequestAddress::<u32, String>::new(&name);
    call_on_context(&vx, move |_| {
        consumer.handler(|request| {
            let answer = request.body().to_string();
            request.reply(answer)
        })?;
        Ok(())
    })
    .await
    .unwrap();
    let reply = bus.request(&lookup, 42).await.unwrap();
    assert_eq!(reply, "42");
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn typed_subscribers_round_robin_through_replies_and_failure(vx: Vertx) {
    const FIND: RequestAddress<u32, String> = RequestAddress::new("find");
    let bus = vx.event_bus();
    call_on_context(&vx, |vertx| {
        let bus = vertx.event_bus();
        bus.request_consumer(&FIND)?.handler(|request| {
            if *request.body() == 44 {
                return request.fail(404, "missing");
            }
            let (body, headers, reply) = request.into_parts();
            assert_eq!(body, 42);
            assert_eq!(
                headers.get_all("query").collect::<Vec<_>>(),
                ["first", "second"]
            );
            reply.reply_with(
                "found".to_owned(),
                DeliveryOptions::new().header("matched", "yes"),
            )
        })?;
        bus.request_consumer(&FIND)?.handler(|request| {
            assert_eq!(*request.body(), 43);
            request.reply_with(
                "second".to_owned(),
                DeliveryOptions::new().header("source", "direct"),
            )
        })?;
        Ok(())
    })
    .await
    .unwrap();

    let caller = async {
        let response = bus
            .request_message_with(
                &FIND,
                42,
                RequestOptions::new()
                    .header("query", "first")
                    .header("query", "second"),
            )
            .await
            .unwrap();
        assert_eq!(response.body(), "found");
        assert_eq!(response.headers().get("matched"), Some("yes"));
        let response = bus.request_message(&FIND, 43).await.unwrap();
        let (body, headers) = response.into_parts();
        assert_eq!(body, "second");
        assert_eq!(headers.get("source"), Some("direct"));
        let failure = bus.request(&FIND, 44).await;
        assert!(matches!(
            failure,
            Err(VertxError::RecipientFailure { code: 404, .. })
        ));
    };
    caller.await;
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test(start_paused = true)]
async fn typed_timeout_covers_admission_and_late_replies(vx: Vertx) {
    const FULL: RequestAddress<u32, ()> = RequestAddress::new("full");
    let bus = vx.event_bus();
    let (entered, started) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let (report, late_reply) = oneshot::channel();
    call_on_context(&vx, move |vertx| {
        let mut warmup = Some((entered, wait));
        let mut report = Some(report);
        vertx
            .event_bus()
            .request_consumer_with(&FULL, ConsumerOptions::new().with_capacity(1))?
            .handler(move |request| {
                let warmup = warmup.take();
                let report = if *request.body() == 1 {
                    report.take()
                } else {
                    None
                };
                async move {
                    if let Some((entered, wait)) = warmup {
                        assert_eq!(*request.body(), 0);
                        entered.send(()).unwrap();
                        wait.await.unwrap();
                    }
                    assert_ne!(*request.body(), 2, "timed-out admission cannot enqueue");
                    let result = request.reply(());
                    if let Some(report) = report {
                        report.send(result).unwrap();
                        Ok(())
                    } else {
                        result
                    }
                }
            })?;
        Ok(())
    })
    .await
    .unwrap();
    // Use the EventLoop clock for the warmup, independently of paused sender time.
    let warmup = call_on_context(&vx, |vertx| {
        let bus = vertx.event_bus();
        vertx.spawn_local(async move { bus.request(&FULL, 0).await })
    })
    .await
    .unwrap();
    started.await.unwrap();
    let reply_timeout = Duration::from_secs(1);
    let admission_timeout = Duration::from_millis(5);
    let mut first =
        pin!(bus.request_with(&FULL, 1, RequestOptions::new().with_timeout(reply_timeout)));
    let mut second = pin!(bus.request_with(
        &FULL,
        2,
        RequestOptions::new().with_timeout(admission_timeout)
    ));
    poll_fn(|cx| {
        assert!(first.as_mut().poll(cx).is_pending());
        assert!(second.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    assert_eq!(vx.diagnostics().queued_messages, 1);
    assert_eq!(vx.diagnostics().waiting_senders, 1);
    assert!(
        matches!(second.await, Err(VertxError::Timeout(duration)) if duration == admission_timeout)
    );
    assert!(matches!(first.await, Err(VertxError::Timeout(duration)) if duration == reply_timeout));
    tokio::time::resume();
    release.send(()).unwrap();
    warmup.await.unwrap();
    assert!(matches!(
        late_reply.await.unwrap(),
        Err(VertxError::ReplyClosed)
    ));
    assert_eq!(vx.diagnostics().queued_messages, 0);
    bus.request(&FULL, 3).await.unwrap();
    vx.close().await.unwrap();
}

struct DropNotice(Option<oneshot::Sender<()>>);
impl Drop for DropNotice {
    fn drop(&mut self) {
        if let Some(done) = self.0.take() {
            let _ = done.send(());
        }
    }
}

fn echo(request: RequestMessage<u32, u32>) -> Result<()> {
    let value = *request.body();
    request.reply(value)
}

#[rstest]
#[case::event_loop(false)]
#[case::worker(true)]
#[tokio::test]
async fn unregister_drains_only_one_subscription(#[case] on_worker: bool, vx: Vertx) {
    const CANCEL: RequestAddress<(), ()> = RequestAddress::new("cancel");
    const KEEP: RequestAddress<u32, u32> = RequestAddress::new("keep");
    let (ready_tx, ready_rx) = oneshot::channel();
    let (started, entered) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    let (destroyed, mut destruction) = oneshot::channel();
    let register = move |vertx: Vertx| {
        let bus = vertx.event_bus();
        drop(bus.request_consumer(&KEEP)?.handler(echo)?);
        let mut signals = Some((started, destroyed, gate));
        let handle = bus
            .request_consumer_with(&CANCEL, ConsumerOptions::new().with_capacity(1))?
            .handler(move |request| {
                let (started, destroyed, gate) = signals.take().expect("one in-flight request");
                async move {
                    let _notice = DropNotice(Some(destroyed));
                    started.send(()).unwrap();
                    gate.await.unwrap();
                    request.reply(())
                }
            })?;
        ready_tx.send(handle).map_err(|_| VertxError::ReplyClosed)
    };
    if on_worker {
        vx.deploy_worker(worker(move |vertx| ready(register(vertx))))
            .await
            .unwrap();
    } else {
        vx.deploy(local(move |vertx| ready(register(vertx))))
            .await
            .unwrap();
    }
    let handle = ready_rx.await.unwrap();
    let bus = vx.event_bus();
    assert_eq!(bus.request(&KEEP, 1).await.unwrap(), 1);

    let b = bus.clone();
    let client = tokio::spawn(async move { b.request(&CANCEL, ()).await });
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .unwrap()
        .unwrap();
    assert!(!client.is_finished());
    let mut buffered = pin!(bus.request(&CANCEL, ()));
    assert!(futures::poll!(buffered.as_mut()).is_pending());
    assert_eq!(vx.diagnostics().queued_messages, 1);
    let mut waiting = pin!(bus.request(&CANCEL, ()));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    assert_eq!(vx.diagnostics().waiting_senders, 1);

    let mut cleanup = pin!(handle.unregister());
    assert!(matches!(
        bus.request(&CANCEL, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    assert!(matches!(waiting.await, Err(VertxError::ChannelClosed(_))));
    assert!(matches!(buffered.await, Err(VertxError::ReplyClosed)));
    assert!(futures::poll!(cleanup.as_mut()).is_pending());
    assert!(matches!(
        destruction.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    release.send(()).unwrap();
    cleanup.await.unwrap();
    handle.closed().await.unwrap();
    destruction.try_recv().unwrap();
    client.await.unwrap().unwrap();
    assert_eq!(bus.request(&KEEP, 2).await.unwrap(), 2);
    vx.close().await.unwrap();
}
