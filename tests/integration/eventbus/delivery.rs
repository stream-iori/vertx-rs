use crate::support::{
    call_on_context, echo, local, observe, observe_on_instance, start_local, vertx,
};
use rstest::rstest;
use tokio::sync::mpsc;
use vertx_rs::eventbus::{
    ConsumerBuilder, DeliveryOptions, Headers, Message, MessageAddress, RequestAddress,
};
use vertx_rs::{Vertx, VertxError};

#[rstest]
#[tokio::test]
async fn message_consumer_owns_its_runtime_address(vertx: Vertx) {
    let event_bus = vertx.event_bus();
    let (_task, mut observed) = call_on_context(&vertx, |ctx| {
        let consumer = {
            let name = String::from("reading.runtime");
            let address = MessageAddress::<u32>::new(&name);
            ctx.vertx().event_bus().consumer(&address).unwrap()
        };
        let name = String::from("reading.runtime");
        assert_eq!(consumer.address(), name);
        observe(consumer, None)
    })
    .await
    .unwrap();
    let name = String::from("reading.runtime");
    let address = MessageAddress::new(&name);
    let report = event_bus.publish(&address, 1u32).unwrap();
    assert_eq!(report.enqueued, 1);
    assert_eq!(report.dropped, 0);
    assert_eq!(observed.recv().await.unwrap().into_body(), 1);
    event_bus.send(&address, 2).await.unwrap();
    assert_eq!(observed.recv().await.unwrap().into_body(), 2);
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn sender_defaults_apply_to_send_and_try_send_without_requiring_clone(vertx: Vertx) {
    #[derive(Debug)]
    struct Reading(u32);
    const INPUT: MessageAddress<Reading> = MessageAddress::new("readings");
    let sender = {
        let address = INPUT.address().to_owned();
        vertx
            .event_bus()
            .sender(&MessageAddress::new(&address))
            .with_header("tag", "a")
            .with_header("tag", "b")
    };
    assert_eq!(sender.address(), INPUT.address());
    assert_eq!(sender.try_send(Reading(0)).unwrap_err().into_inner().0, 0);

    let (_, mut inbox) = observe_on_instance(&vertx, &INPUT, Default::default(), None).await;
    let mut headers = Headers::new();
    headers.append("source", "sensor");
    let other = sender.clone().with_headers(headers.clone());
    other.send(Reading(1)).await.unwrap();
    assert_eq!(inbox.recv().await.unwrap().headers(), &headers);

    sender.try_send(Reading(2)).unwrap();
    let message = inbox.recv().await.unwrap();
    assert_eq!(
        message.headers().get_all("tag").collect::<Vec<_>>(),
        ["a", "b"]
    );
    sender
        .send_with_options(Reading(3), DeliveryOptions::new())
        .await
        .unwrap();
    assert!(inbox.recv().await.unwrap().headers().is_empty());
    sender.clone().send(Reading(4)).await.unwrap();
    assert_eq!(inbox.recv().await.unwrap().headers(), message.headers());

    let options = DeliveryOptions::new().with_header("id", "42");
    other
        .send_with_options(Reading(5), options.clone())
        .await
        .unwrap();
    assert_eq!(inbox.recv().await.unwrap().headers(), options.headers());
    other.try_send(Reading(6)).unwrap();
    assert_eq!(inbox.recv().await.unwrap().headers(), &headers);
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn permits_keep_the_reserved_defaults_unless_explicitly_replaced(vertx: Vertx) {
    const INPUT: MessageAddress<u32> = MessageAddress::new("permit.headers");
    let (_, mut inbox) = observe_on_instance(&vertx, &INPUT, Default::default(), None).await;
    let sender = vertx
        .event_bus()
        .sender(&INPUT)
        .with_header("tag", "original");
    let permit = sender.reserve().await.unwrap();
    let defaults = DeliveryOptions::new().with_header("source", "new");
    let sender = sender.with_options(defaults.clone());

    permit.send(1).unwrap();
    assert_eq!(
        inbox.recv().await.unwrap().headers().get("tag"),
        Some("original")
    );
    let permit = sender.reserve().await.unwrap();
    permit.send_with_options(2, DeliveryOptions::new()).unwrap();
    assert!(inbox.recv().await.unwrap().headers().is_empty());
    let permit = sender.reserve().await.unwrap();
    let once = DeliveryOptions::new().with_header("once", "yes");
    permit.send_with_options(3, once.clone()).unwrap();
    assert_eq!(inbox.recv().await.unwrap().headers(), once.headers());
    sender.reserve().await.unwrap().send(4).unwrap();
    assert_eq!(inbox.recv().await.unwrap().headers(), defaults.headers());
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn verticles_communicate_through_their_bound_buses(vertx: Vertx) {
    const UPSTREAM: RequestAddress<String, String> = RequestAddress::new("upstream");
    const CALLER: RequestAddress<String, String> = RequestAddress::new("caller");
    echo(&vertx, &UPSTREAM).await;
    vertx
        .deploy(local(|ctx| async move {
            let event_bus = ctx.vertx().event_bus();
            ctx.vertx().event_bus().on_request(&CALLER, move |env| {
                let event_bus = event_bus.clone();
                async move {
                    let response = event_bus.request(&UPSTREAM, env.body().clone()).await?;
                    env.reply(response)
                }
            })?;
            Ok(())
        }))
        .await
        .unwrap();
    assert_eq!(
        vertx
            .event_bus()
            .request(&CALLER, "hello".to_owned())
            .await
            .unwrap(),
        "hello"
    );
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn registration_in_stopping_deployment_is_rejected(vertx: Vertx) {
    const LATE: MessageAddress<()> = MessageAddress::new("late");
    struct LateConsumer(Option<ConsumerBuilder<Message<()>>>);
    impl vertx_rs::Verticle for LateConsumer {
        async fn start(&mut self, ctx: &vertx_rs::EventLoopContext) -> vertx_rs::Result<()> {
            self.0 = Some(ctx.vertx().event_bus().consumer(&LATE)?);
            Ok(())
        }
        async fn stop(&mut self, ctx: &vertx_rs::StopContext) -> vertx_rs::Result<()> {
            assert!(vertx_rs::EventLoopContext::try_current().is_err());

            assert!(matches!(
                            self.0.take().unwrap().register(|_| Ok(())),
            Err(VertxError::DeploymentUnavailable(id)) if id==ctx.deployment_id()
                        ));
            Ok(())
        }
    }
    let deployment = vertx.deploy(LateConsumer(None)).await.unwrap();
    deployment.stop().await.unwrap();
    assert_eq!(vertx.diagnostics_snapshot().active_consumers, 0);
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn undeploy_removes_only_its_own_subscribers(vertx: Vertx) {
    const SHARED: MessageAddress<u32> = MessageAddress::new("shared");
    let register = |ctx: vertx_rs::EventLoopContext| async move {
        observe(ctx.vertx().event_bus().consumer(&SHARED)?, None)
    };
    let (first, (removed, _)) = start_local(&vertx, register).await;
    let (_second, (_retained, mut retained)) = start_local(&vertx, register).await;
    let event_bus = vertx.event_bus();
    let (_instance, mut instance) =
        observe_on_instance(&vertx, &SHARED, Default::default(), None).await;

    first.stop().await.unwrap();

    assert_eq!(vertx.diagnostics_snapshot().active_consumers, 2);
    event_bus.publish(&SHARED, 42).unwrap();
    assert_eq!(retained.recv().await.unwrap().into_body(), 42);
    assert_eq!(instance.recv().await.unwrap().into_body(), 42);
    assert!(matches!(
        removed.wait_closed().await,
        Err(VertxError::DeploymentUnavailable(id)) if id == first.id()
    ));
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn instance_bus_only_binds_to_contexts_in_the_same_instance(vertx: Vertx) {
    const OWNED: MessageAddress<u32> = MessageAddress::new("owned");
    const FOREIGN: MessageAddress<u32> = MessageAddress::new("foreign");
    let other = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let candidate = call_on_context(&other, |ctx| ctx.vertx().event_bus().consumer(&FOREIGN))
        .await
        .unwrap();

    let foreign_bus = other.event_bus();
    let id = vertx
        .deploy(local(move |ctx| async move {
            assert!(matches!(
                foreign_bus.receiver(&FOREIGN),
                Err(VertxError::ContextMismatch)
            ));
            assert!(matches!(
                foreign_bus.on_message(&FOREIGN, |_| Ok(())),
                Err(VertxError::ContextMismatch)
            ));
            assert!(matches!(
                candidate.register(|_| Ok(())),
                Err(VertxError::ContextMismatch)
            ));
            ctx.vertx().event_bus().on_message(&OWNED, |_| Ok(()))?;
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
        vertx.event_bus().send(&OWNED, 42).await,
        Err(VertxError::NoConsumer(_))
    ));
    other.event_bus().send(&FOREIGN, 42).await.unwrap();
    assert_eq!(observed.recv().await.unwrap().into_body(), 42);

    other.close().await.unwrap();
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn message_passing_between_consumer_tasks(vertx: Vertx) {
    const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");
    const FORWARD: RequestAddress<u32, u32> = RequestAddress::new("forward");
    vertx
        .deploy(local(|ctx| async move {
            let event_bus = ctx.vertx().event_bus();
            ctx.vertx().event_bus().on_request(&DOUBLE, |env| {
                let n = *env.body() * 2;
                env.reply(n)
            })?;
            ctx.vertx().event_bus().on_request(&FORWARD, move |env| {
                let event_bus = event_bus.clone();
                async move {
                    let n = event_bus.request(&DOUBLE, *env.body()).await?;
                    env.reply(n)
                }
            })?;
            Ok(())
        }))
        .await
        .unwrap();
    assert_eq!(vertx.event_bus().request(&FORWARD, 21).await.unwrap(), 42);
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn send_supports_non_unpin_messages_and_close_discards_queued_messages(vertx: Vertx) {
    struct PinnedMessage {
        value: u32,
        _pin: std::marker::PhantomPinned,
    }
    const PINNED: MessageAddress<PinnedMessage> = MessageAddress::new("pinned");
    let event_bus = vertx.event_bus();
    let (sent, mut seen) = mpsc::unbounded_channel();
    let handler = call_on_context(&vertx, move |ctx| {
        let mut stopping = Some(ctx.wait_for_stop_signal());
        ctx.vertx()
            .event_bus()
            .consumer(&PINNED)?
            .max_concurrency(1)
            .register(move |envelope| {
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
    event_bus
        .send(
            &PINNED,
            PinnedMessage {
                value: 42,
                _pin: std::marker::PhantomPinned,
            },
        )
        .await
        .unwrap();
    assert_eq!(seen.recv().await.unwrap(), 42);
    event_bus
        .send(
            &PINNED,
            PinnedMessage {
                value: 43,
                _pin: std::marker::PhantomPinned,
            },
        )
        .await
        .unwrap();
    vertx.close().await.unwrap();
    assert!(matches!(
        handler.wait_closed().await,
        Err(VertxError::VertxClosed)
    ));
    assert!(seen.recv().await.is_none());
}

#[rstest]
#[tokio::test]
async fn a_shared_bus_registers_on_the_calling_context(vertx: Vertx) {
    const PING: RequestAddress<(), u32> = RequestAddress::new("shared.ping");
    const LOCAL: RequestAddress<(), u32> = RequestAddress::new("shared.local");
    let event_bus = vertx.event_bus();
    assert!(matches!(
        event_bus.receiver(&PING),
        Err(VertxError::ContextMismatch)
    ));
    assert!(matches!(
        event_bus.respond(&PING, |_| async { 0 }),
        Err(VertxError::ContextMismatch)
    ));
    let (send, receive) = tokio::sync::oneshot::channel();
    let worker = vertx
        .deploy_worker(crate::support::worker(move |_| async move {
            assert!(matches!(
                event_bus.consumer(&LOCAL)?.respond_local(|_| async { 0 }),
                Err(VertxError::ContextMismatch)
            ));
            assert!(matches!(
                event_bus
                    .consumer(&LOCAL)?
                    .register_local(|request| request.reply(0)),
                Err(VertxError::ContextMismatch)
            ));
            event_bus.respond(&PING, |_| async { 42 })?;
            let builder = event_bus.consumer(&LOCAL)?;
            assert!(send.send((event_bus, builder)).is_ok());
            Ok(())
        }))
        .await
        .unwrap();
    let (event_bus, worker_builder) = receive.await.unwrap();
    let retained = event_bus.clone();
    let service = vertx
        .deployer()
        .start(async move |_| {
            assert!(matches!(
                worker_builder.respond(|_| async { 0 }),
                Err(VertxError::ContextMismatch)
            ));
            let count = std::rc::Rc::new(std::cell::Cell::new(0));
            event_bus.consumer(&LOCAL)?.respond_local(move |_| {
                let count = count.clone();
                async move {
                    tokio::task::yield_now().await;
                    count.set(count.get() + 1);
                    count.get()
                }
            })?;
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(retained.request(&PING, ()).await.unwrap(), 42);
    assert_eq!(retained.request(&LOCAL, ()).await.unwrap(), 1);
    worker.stop().await.unwrap();
    assert!(matches!(
        retained.request(&PING, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    assert_eq!(retained.request(&LOCAL, ()).await.unwrap(), 2);
    service.stop().await.unwrap();
    assert_eq!(vertx.diagnostics_snapshot().active_consumers, 0);
    vertx.close().await.unwrap();
}
