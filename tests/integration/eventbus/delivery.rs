use crate::support::{
    call_on_context, echo, local, observe, observe_on_instance, runtime, start_local,
};
use rstest::rstest;
use tokio::sync::mpsc;
use vertx_rs::eventbus::{
    ConsumerBuilder, ConsumerOptions, Message, MessageAddress, RequestAddress,
};
use vertx_rs::{VertxError, VertxRuntime};

#[rstest]
#[tokio::test]
async fn message_consumer_owns_its_runtime_address(runtime: VertxRuntime) {
    let vx = runtime.vertx_handle();
    let bus = vx.event_bus();
    let (_task, mut observed) = call_on_context(vx, |vertx| {
        let consumer = {
            let name = String::from("reading.runtime");
            let address = MessageAddress::<u32>::new(&name);
            vertx.consumer_builder(&address).unwrap()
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
async fn verticles_communicate_through_their_bound_buses(runtime: VertxRuntime) {
    let vx = runtime.vertx_handle();
    const UPSTREAM: RequestAddress<String, String> = RequestAddress::new("upstream");
    const CALLER: RequestAddress<String, String> = RequestAddress::new("caller");
    echo(vx, &UPSTREAM).await;
    vx.deploy(local(|vertx| async move {
        let bus = vertx.event_bus();
        vertx.on_request(&CALLER, move |env| {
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
    let vx = runtime.vertx_handle();
    const LATE: MessageAddress<()> = MessageAddress::new("late");
    struct LateConsumer(Option<ConsumerBuilder<Message<()>>>);
    impl vertx_rs::Verticle for LateConsumer {
        async fn start(&mut self, vertx: &vertx_rs::EventLoopContext) -> vertx_rs::Result<()> {
            self.0 = Some(vertx.consumer_builder(&LATE)?);
            Ok(())
        }
        async fn stop(&mut self, vertx: &vertx_rs::StopContext) -> vertx_rs::Result<()> {
            assert!(vertx_rs::EventLoopContext::try_current().is_err());

            assert!(matches!(
                            self.0.take().unwrap().register(|_| Ok(())),
            Err(VertxError::DeploymentUnavailable(id)) if id==vertx.deployment_id()
                        ));
            Ok(())
        }
    }
    let deployment = vx.deploy(LateConsumer(None)).await.unwrap();
    deployment.stop().await.unwrap();
    assert_eq!(vx.diagnostics_snapshot().active_consumers, 0);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn undeploy_removes_only_its_own_subscribers(runtime: VertxRuntime) {
    let vx = runtime.vertx_handle();
    const SHARED: MessageAddress<u32> = MessageAddress::new("shared");
    let register = |vertx: vertx_rs::EventLoopContext| async move {
        observe(vertx.consumer_builder(&SHARED)?, None)
    };
    let (first, (removed, _)) = start_local(vx, register).await;
    let (_second, (_retained, mut retained)) = start_local(vx, register).await;
    let bus = vx.event_bus();
    let (_instance, mut instance) =
        observe_on_instance(vx, &SHARED, Default::default(), None).await;

    first.stop().await.unwrap();

    assert_eq!(vx.diagnostics_snapshot().active_consumers, 2);
    bus.publish(&SHARED, 42).unwrap();
    assert_eq!(retained.recv().await.unwrap().into_body(), 42);
    assert_eq!(instance.recv().await.unwrap().into_body(), 42);
    assert!(matches!(
        removed.wait_closed().await,
        Err(VertxError::DeploymentUnavailable(id)) if id == first.id()
    ));
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn instance_bus_only_binds_to_contexts_in_the_same_instance(runtime: VertxRuntime) {
    let vx = runtime.vertx_handle();
    const OWNED: MessageAddress<u32> = MessageAddress::new("owned");
    const FOREIGN: MessageAddress<u32> = MessageAddress::new("foreign");
    let other_runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let other = other_runtime.vertx_handle().clone();
    let candidate = call_on_context(&other, |ctx| ctx.consumer_builder(&FOREIGN))
        .await
        .unwrap();

    let id = vx
        .deploy(local(move |vertx| async move {
            assert!(matches!(
                candidate.register(|_| Ok(())),
                Err(VertxError::ContextMismatch)
            ));
            vertx.on_message(&OWNED, |_| Ok(()))?;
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
async fn message_passing_between_consumer_tasks(runtime: VertxRuntime) {
    let vx = runtime.vertx_handle();
    const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");
    const FORWARD: RequestAddress<u32, u32> = RequestAddress::new("forward");
    vx.deploy(local(|vertx| async move {
        let bus = vertx.event_bus();
        vertx.on_request(&DOUBLE, |env| {
            let n = *env.body() * 2;
            env.reply(n)
        })?;
        vertx.on_request(&FORWARD, move |env| {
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
async fn send_supports_non_unpin_messages_and_close_discards_queued_messages(
    runtime: VertxRuntime,
) {
    let vx = runtime.vertx_handle();
    struct PinnedMessage {
        value: u32,
        _pin: std::marker::PhantomPinned,
    }
    const PINNED: MessageAddress<PinnedMessage> = MessageAddress::new("pinned");
    let bus = vx.event_bus();
    let (sent, mut seen) = mpsc::unbounded_channel();
    let handler = call_on_context(vx, move |vertx| {
        let mut stopping = Some(vertx.wait_for_stop_signal());
        vertx.on_message_with_options(
            &PINNED,
            ConsumerOptions::new().with_max_concurrency(1),
            move |envelope| {
                sent.send(envelope.body().value).unwrap();
                let stopping = stopping.take();
                async move {
                    if let Some(stopping) = stopping {
                        stopping.await;
                    }
                    Ok(())
                }
            },
        )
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
        handler.wait_closed().await,
        Err(VertxError::VertxClosed)
    ));
    assert!(seen.recv().await.is_none());
}
