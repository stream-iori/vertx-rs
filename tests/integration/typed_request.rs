//! Type-safe request routing, backpressure and subscription lifecycle.

use super::support::{call_on_context, local, runtime, worker};
use rstest::rstest;
use std::cell::Cell;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{
    Result, VertxError, VertxRuntime,
    eventbus::{DeliveryOptions, Headers, MessageAddress, Request, RequestAddress, RequestOptions},
};

#[test]
fn header_values_outlive_the_lookup_key() {
    let mut headers = Headers::new();
    headers.append("tag", "first");
    headers.append("Tag", "different key");
    headers.append("tag", "second");

    let values = {
        let key = String::from("tag");
        headers.get_all(&key).collect::<Vec<_>>()
    };
    assert_eq!(values, ["first", "second"]);
    assert_eq!(headers.get_all("missing").next(), None);
}

#[rstest]
#[tokio::test]
async fn a_live_address_rejects_conflicting_protocols(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const LOOKUP: RequestAddress<u32, String> = RequestAddress::new("lookup");
    const WRONG_BODY: RequestAddress<u16, String> = RequestAddress::new("lookup");
    const WRONG_REPLY: RequestAddress<u32, bool> = RequestAddress::new("lookup");
    const MESSAGE: MessageAddress<u32> = MessageAddress::new("lookup");
    let event_bus = vertx.event_bus();
    let address = LOOKUP.address();

    assert!(matches!(
        event_bus.request(&LOOKUP, 1).await,
        Err(VertxError::NoConsumer(_))
    ));
    let subscription = call_on_context(vertx, move |ctx| {
        let consumer = ctx.vertx().event_bus().request_consumer(&LOOKUP)?;
        assert_eq!(consumer.address(), address);
        let subscription = consumer.register(|request| request.reply("ok".to_owned()))?;
        assert!(matches!(
            ctx.vertx().event_bus().on_request(&WRONG_BODY, |_| Ok(())),
            Err(VertxError::TypeMismatch(_))
        ));
        assert!(matches!(
            ctx.vertx().event_bus().on_request(&WRONG_REPLY, |_| Ok(())),
            Err(VertxError::TypeMismatch(_))
        ));
        assert!(matches!(
            ctx.vertx().event_bus().on_message(&MESSAGE, |_| Ok(())),
            Err(VertxError::TypeMismatch(_))
        ));
        Ok(subscription)
    })
    .await
    .unwrap();
    assert!(matches!(
        event_bus.request(&WRONG_BODY, 1).await,
        Err(VertxError::TypeMismatch(_))
    ));
    assert!(matches!(
        event_bus.request(&WRONG_REPLY, 1).await,
        Err(VertxError::TypeMismatch(_))
    ));
    assert!(matches!(
        event_bus.send(&MESSAGE, 1).await,
        Err(VertxError::TypeMismatch(_))
    ));
    assert!(matches!(
        event_bus.publish(&MESSAGE, 1),
        Err(VertxError::TypeMismatch(_))
    ));
    assert_eq!(vertx.diagnostics_snapshot().active_consumers, 1);
    assert_eq!(vertx.diagnostics_snapshot().queued_messages, 0);

    subscription.unsubscribe().await.unwrap();
    assert!(matches!(
        event_bus.request(&LOOKUP, 1).await,
        Err(VertxError::NoConsumer(_))
    ));
    let replacement = call_on_context(vertx, |ctx| {
        let subscription = ctx.vertx().event_bus().on_message(&MESSAGE, |_| Ok(()))?;
        assert!(matches!(
            ctx.vertx().event_bus().on_request(&LOOKUP, |_| Ok(())),
            Err(VertxError::TypeMismatch(_))
        ));
        Ok(subscription)
    })
    .await
    .unwrap();
    assert!(matches!(
        event_bus.request(&LOOKUP, 1).await,
        Err(VertxError::TypeMismatch(_))
    ));
    replacement.unsubscribe().await.unwrap();
    call_on_context(vertx, |ctx| {
        ctx.vertx()
            .event_bus()
            .on_request(&WRONG_REPLY, |request| request.reply(true))?;
        Ok(())
    })
    .await
    .unwrap();
    assert!(event_bus.request(&WRONG_REPLY, 1).await.unwrap());
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn synchronous_and_asynchronous_handlers_share_an_address(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const ADDRESS: RequestAddress<u32, u32> = RequestAddress::new("mixed-handlers");
    call_on_context(vertx, |ctx| {
        ctx.vertx().event_bus().on_request(&ADDRESS, |request| {
            let value = *request.body();
            request.reply(value + 1)
        })?;
        ctx.vertx()
            .event_bus()
            .on_request(&ADDRESS, |request| async move {
                tokio::task::yield_now().await;
                let value = *request.body();
                request.reply(value + 2)
            })?;
        Ok(())
    })
    .await
    .unwrap();

    let event_bus = vertx.event_bus();
    for expected in [41, 42, 41] {
        assert_eq!(event_bus.request(&ADDRESS, 40).await.unwrap(), expected);
    }
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn request_and_reply_can_carry_send_only_bodies(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const COUNTER: RequestAddress<Cell<u32>, Cell<u32>> = RequestAddress::new("counter");
    call_on_context(vertx, |ctx| {
        ctx.vertx().event_bus().on_request(&COUNTER, |request| {
            let (body, reply_sender) = request.into_body_and_reply();
            body.set(body.get() + 1);
            reply_sender.send(body)
        })?;
        Ok(())
    })
    .await
    .unwrap();

    let reply = vertx
        .event_bus()
        .request(&COUNTER, Cell::new(41))
        .await
        .unwrap();
    assert_eq!(reply.into_inner(), 42);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn request_consumer_owns_its_runtime_address(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let event_bus = vertx.event_bus();
    call_on_context(vertx, move |ctx| {
        let consumer = {
            let name = String::from("lookup.runtime");
            ctx.vertx()
                .event_bus()
                .request_consumer(&RequestAddress::<u32, String>::new(&name))
                .unwrap()
        };
        let name = String::from("lookup.runtime");
        assert_eq!(consumer.address(), name);

        consumer.register(|request| {
            let answer = request.body().to_string();
            request.reply(answer)
        })?;
        Ok(())
    })
    .await
    .unwrap();
    let name = String::from("lookup.runtime");
    let lookup = RequestAddress::<u32, String>::new(&name);
    let reply = event_bus.request(&lookup, 42).await.unwrap();
    assert_eq!(reply, "42");
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn typed_subscribers_round_robin_through_replies_and_failure(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const FIND: RequestAddress<u32, String> = RequestAddress::new("find");
    let event_bus = vertx.event_bus();
    call_on_context(vertx, |ctx| {
        ctx.vertx().event_bus().on_request(&FIND, |request| {
            if *request.body() == 44 {
                return request.fail(404, "missing");
            }
            let (body, headers, reply_sender) = request.into_parts();
            assert_eq!(body, 42);
            assert_eq!(
                headers.get_all("query").collect::<Vec<_>>(),
                ["first", "second"]
            );
            reply_sender.send_with_options(
                "found".to_owned(),
                DeliveryOptions::new().with_header("matched", "yes"),
            )
        })?;
        ctx.vertx().event_bus().on_request(&FIND, |request| {
            assert_eq!(*request.body(), 43);
            request.reply_with_options(
                "second".to_owned(),
                DeliveryOptions::new().with_header("source", "direct"),
            )
        })?;
        Ok(())
    })
    .await
    .unwrap();

    let caller = async {
        let response = event_bus
            .request_full_with_options(
                &FIND,
                42,
                RequestOptions::new()
                    .with_header("query", "first")
                    .with_header("query", "second"),
            )
            .await
            .unwrap();
        assert_eq!(response.body(), "found");
        assert_eq!(response.headers().get("matched"), Some("yes"));
        let response = event_bus.request_full(&FIND, 43).await.unwrap();
        let (body, headers) = response.into_parts();
        assert_eq!(body, "second");
        assert_eq!(headers.get("source"), Some("direct"));
        let failure = event_bus.request(&FIND, 44).await;
        assert!(matches!(
            failure,
            Err(VertxError::RequestRejected { code: 404, .. })
        ));
    };
    caller.await;
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test(start_paused = true)]
async fn typed_timeout_covers_admission_and_late_replies(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const FULL: RequestAddress<u32, ()> = RequestAddress::new("full");
    let event_bus = vertx.event_bus();
    let (entered, started) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let (report, late_reply) = oneshot::channel();
    call_on_context(vertx, move |ctx| {
        let mut warmup = Some((entered, wait));
        let mut report = Some(report);
        ctx.vertx()
            .event_bus()
            .request_consumer(&FULL)?
            .queue_capacity(1)
            .max_concurrency(1)
            .register(move |request| {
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
    let warmup = call_on_context(vertx, |ctx| {
        let event_bus = ctx.vertx().event_bus();
        ctx.spawn(async move { event_bus.request(&FULL, 0).await })
    })
    .await
    .unwrap();
    started.await.unwrap();
    let reply_timeout = Duration::from_secs(1);
    let admission_timeout = Duration::from_millis(5);
    let mut first = pin!(event_bus.request_with_options(
        &FULL,
        1,
        RequestOptions::new().with_timeout(reply_timeout)
    ));
    let mut second = pin!(event_bus.request_with_options(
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
    assert_eq!(vertx.diagnostics_snapshot().queued_messages, 1);
    assert_eq!(vertx.diagnostics_snapshot().waiting_senders, 1);
    // The warmup and first request were admitted, the second is waiting for capacity.
    assert_eq!(vertx.diagnostics_snapshot().waiting_replies, 2);
    assert!(
        matches!(second.await, Err(VertxError::RequestTimeout(duration)) if duration == admission_timeout)
    );
    assert_eq!(vertx.diagnostics_snapshot().waiting_replies, 2);
    assert_eq!(vertx.diagnostics_snapshot().waiting_senders, 0);
    assert!(
        matches!(first.await, Err(VertxError::RequestTimeout(duration)) if duration == reply_timeout)
    );
    assert_eq!(vertx.diagnostics_snapshot().waiting_replies, 1);
    tokio::time::resume();
    release.send(()).unwrap();
    warmup.await.unwrap().unwrap();
    assert!(matches!(
        late_reply.await.unwrap(),
        Err(VertxError::ReplyClosed)
    ));
    assert_eq!(vertx.diagnostics_snapshot().queued_messages, 0);
    event_bus.request(&FULL, 3).await.unwrap();
    assert_eq!(vertx.diagnostics_snapshot().waiting_replies, 0);
    runtime.close().await.unwrap();
}

struct DropNotice(Option<oneshot::Sender<()>>);
impl Drop for DropNotice {
    fn drop(&mut self) {
        if let Some(done) = self.0.take() {
            let _ = done.send(());
        }
    }
}

fn echo(request: Request<u32, u32>) -> Result<()> {
    let value = *request.body();
    request.reply(value)
}

#[rstest]
#[case::event_loop(false)]
#[case::worker(true)]
#[tokio::test]
async fn unregister_drains_only_one_subscription(#[case] on_worker: bool, runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const CANCEL: RequestAddress<(), ()> = RequestAddress::new("cancel");
    const KEEP: RequestAddress<u32, u32> = RequestAddress::new("keep");
    let (ready_tx, ready_rx) = oneshot::channel();
    let (started, entered) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    let (destroyed, mut destruction) = oneshot::channel();
    macro_rules! register {
        ($ctx:expr) => {{
            let ctx = $ctx;

            drop(ctx.vertx().event_bus().on_request(&KEEP, echo)?);
            let mut signals = Some((started, destroyed, gate));
            let handle = ctx
                .vertx()
                .event_bus()
                .request_consumer(&CANCEL)?
                .queue_capacity(1)
                .max_concurrency(1)
                .register(move |request| {
                    let (started, destroyed, gate) = signals.take().expect("one in-flight request");
                    async move {
                        let _notice = DropNotice(Some(destroyed));
                        started.send(()).unwrap();
                        gate.await.unwrap();
                        request.reply(())
                    }
                })?;
            ready_tx.send(handle).map_err(|_| VertxError::ReplyClosed)
        }};
    }
    if on_worker {
        vertx
            .deploy_worker(worker(move |ctx| async move { register!(ctx) }))
            .await
            .unwrap();
    } else {
        vertx
            .deploy(local(move |ctx| async move { register!(ctx) }))
            .await
            .unwrap();
    }
    let handle = ready_rx.await.unwrap();
    let event_bus = vertx.event_bus();
    assert_eq!(event_bus.request(&KEEP, 1).await.unwrap(), 1);

    let b = event_bus.clone();
    let client = tokio::spawn(async move { b.request(&CANCEL, ()).await });
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .unwrap()
        .unwrap();
    assert!(!client.is_finished());
    let mut buffered = pin!(event_bus.request(&CANCEL, ()));
    assert!(futures::poll!(buffered.as_mut()).is_pending());
    assert_eq!(vertx.diagnostics_snapshot().queued_messages, 1);
    let mut waiting = pin!(event_bus.request(&CANCEL, ()));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    assert_eq!(vertx.diagnostics_snapshot().waiting_senders, 1);

    handle.begin_unsubscribe();
    let mut cleanup = pin!(handle.wait_closed());
    assert!(matches!(
        event_bus.request(&CANCEL, ()).await,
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
    handle.wait_closed().await.unwrap();
    destruction.try_recv().unwrap();
    client.await.unwrap().unwrap();
    assert_eq!(event_bus.request(&KEEP, 2).await.unwrap(), 2);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn owned_messages_preserve_allocations_and_headers(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const ADDRESS: RequestAddress<String, Vec<u8>> = RequestAddress::new("owned");
    call_on_context(vertx, |ctx| {
        ctx.vertx().event_bus().on_request(&ADDRESS, |request| {
            let (mut name, headers, reply_sender) = request.into_parts();
            name.make_ascii_uppercase();
            reply_sender.send_with_options(
                name.into_bytes(),
                DeliveryOptions::new().with_headers(headers),
            )
        })?;
        Ok(())
    })
    .await
    .unwrap();
    let event_bus = vertx.event_bus();
    let name = String::from("vertx");
    let allocation = name.as_ptr();
    let reply = event_bus
        .request_full_with_options(
            &ADDRESS,
            name,
            RequestOptions::new().with_header("correlation", "example"),
        )
        .await
        .unwrap();
    assert_eq!(reply.body().as_ptr(), allocation);
    assert_eq!(reply.body(), b"VERTX");
    assert_eq!(reply.headers().get("correlation"), Some("example"));
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn explicit_late_reply_leaves_the_subscription_running() {
    let (runtime, mut errors) = super::support::reporting_runtime();
    let vertx = runtime.vertx();
    const ADDRESS: RequestAddress<u32, u32> = RequestAddress::new("late-automatic-reply");
    let (entered, started) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    call_on_context(vertx, move |ctx| {
        let consumer = ctx.vertx().event_bus().request_consumer(&ADDRESS)?;

        let mut signals = Some((entered, gate));
        consumer.register(move |message| {
            let signals = signals.take();
            async move {
                if let Some((entered, gate)) = signals {
                    entered.send(()).unwrap();
                    gate.await.unwrap();
                }
                let value = *message.body();
                match message.reply(value) {
                    Err(VertxError::ReplyClosed) if value == 1 => Ok(()),
                    result => result,
                }
            }
        })?;
        Ok(())
    })
    .await
    .unwrap();

    let event_bus = vertx.event_bus();
    let timeout = Duration::from_secs(30);
    let mut late = pin!(event_bus.request_with_options(
        &ADDRESS,
        1,
        RequestOptions::new().with_timeout(timeout)
    ));
    assert!(futures::poll!(late.as_mut()).is_pending());
    started.await.unwrap();
    tokio::time::pause();
    tokio::time::advance(timeout).await;
    assert!(matches!(late.await, Err(VertxError::RequestTimeout(_))));
    tokio::time::resume();

    release.send(()).unwrap();
    assert_eq!(event_bus.request(&ADDRESS, 2).await.unwrap(), 2);
    assert!(errors.try_recv().is_err());
    runtime.close().await.unwrap();
}

#[rstest]
#[case::drop_request(false)]
#[case::close_runtime(true)]
#[tokio::test]
async fn ending_request_wakes_reply_sender(runtime: VertxRuntime, #[case] close: bool) {
    const JOB: RequestAddress<oneshot::Sender<vertx_rs::eventbus::ReplySender<()>>, ()> =
        RequestAddress::new("job");
    let vertx = runtime.vertx();
    call_on_context(vertx, |ctx| {
        ctx.vertx().event_bus().on_request(&JOB, |request| {
            let (started, reply) = request.into_body_and_reply();
            assert!(started.send(reply).is_ok());
            Ok(())
        })?;
        Ok(())
    })
    .await
    .unwrap();
    let bus = vertx.event_bus();
    let (started, ready) = oneshot::channel();
    let mut request = Box::pin(bus.request(&JOB, started));
    let mut reply = tokio::select! {
        result = &mut request => panic!("{result:?}"),
        result = ready => result.unwrap(),
    };
    assert!(!reply.is_closed());
    let mut closed = Box::pin(reply.closed());
    assert!(futures::poll!(&mut closed).is_pending());
    assert_eq!(vertx.diagnostics_snapshot().waiting_replies, 1);
    if close {
        runtime.close().await.unwrap();
        assert!(matches!(request.await, Err(VertxError::VertxClosed)));
    } else {
        drop(request);
    }
    assert_eq!(vertx.diagnostics_snapshot().waiting_replies, 0);
    tokio::time::timeout(Duration::from_secs(2), closed)
        .await
        .unwrap();
    assert!(reply.is_closed());
    assert!(matches!(reply.send(()), Err(VertxError::ReplyClosed)));
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn requester_owns_its_address_and_resolves_each_call(runtime: VertxRuntime) {
    struct Value(u32);
    const GET: RequestAddress<Value, Value> = RequestAddress::new("dynamic");
    let vertx = runtime.vertx();
    let bus = vertx.event_bus();
    let client = {
        let name = GET.address().to_owned();
        bus.requester(&RequestAddress::<Value, Value>::new(&name))
            .with_options(RequestOptions::new().with_header("old", "ignored"))
            .with_headers(Headers::new())
            .with_header("id", "a")
            .with_header("id", "b")
    };
    assert_eq!(client.address(), GET.address());
    assert!(matches!(
        client.request(Value(0)).await,
        Err(VertxError::NoConsumer(_))
    ));
    let owner = vertx
        .deployer()
        .start(async |ctx| {
            ctx.vertx().event_bus().on_request(&GET, |request| {
                assert_eq!(request.headers().len(), 2);
                assert_eq!(
                    request.headers().get_all("id").collect::<Vec<_>>(),
                    ["a", "b"]
                );
                let (value, reply) = request.into_body_and_reply();
                reply.send_with_options(value, DeliveryOptions::new().with_header("ok", "yes"))
            })?;
            Ok(())
        })
        .await
        .unwrap();
    let other = client.clone();
    let response = tokio::spawn(async move { other.request_full(Value(7)).await })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.headers().get("ok"), Some("yes"));
    assert_eq!(response.into_body().0, 7);
    owner.stop().await.unwrap();
    vertx
        .deployer()
        .start(async |ctx| {
            ctx.vertx()
                .event_bus()
                .respond(&GET, |value| async move { Value(value.0 + 1) })?;
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(client.request(Value(7)).await.unwrap().0, 8);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn requester_timeout_closes_the_reply_channel(runtime: VertxRuntime) {
    const JOB: RequestAddress<(), ()> = RequestAddress::new("timeout");
    let (owner, (mut inbox, handle)) =
        super::support::start_local(runtime.vertx(), |ctx| async move {
            Ok((
                ctx.vertx().event_bus().subscribe_requests(&JOB)?,
                ctx.handle(),
            ))
        })
        .await;
    let limit = Duration::from_millis(20);
    let client = runtime
        .vertx()
        .event_bus()
        .requester(&JOB)
        .with_timeout(limit);
    assert!(matches!(client.request(()).await, Err(VertxError::RequestTimeout(t)) if t == limit));
    handle
        .spawn(async move {
            let mut reply = inbox.recv().await.unwrap().unwrap().into_reply_sender();
            assert!(reply.is_closed());
            reply.closed().await;
        })
        .unwrap()
        .await
        .unwrap();
    owner.stop().await.unwrap();
    runtime.close().await.unwrap();
}
