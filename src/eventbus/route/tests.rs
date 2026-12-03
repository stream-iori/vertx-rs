//! Route lifecycle, reentrant wakeups and admission accounting.

use super::{Registration, RouteKind, Router, SubscriptionOwner};
use crate::diagnostics::Diagnostics;
use crate::eventbus::envelope::{ErasedEnvelope, MessageTrace};
use crate::scope::WorkScope;
use crate::{
    ContextId, EventBus, Headers, MessageAddress, RequestAddress, Result, TaskId, Vertx, VertxError,
};
use std::sync::Arc;
use std::sync::atomic::Ordering;

#[rstest::fixture]
fn bus() -> EventBus {
    EventBus::new(
        &WorkScope::instance(),
        Diagnostics::new(0, Default::default()),
    )
}

fn register(bus: &EventBus, address: &str, kind: RouteKind) -> Registration {
    let router = bus.router();
    router
        .register(
            address,
            kind,
            SubscriptionOwner {
                context_id: ContextId(0),
                deployment_id: None,
                task_id: TaskId::next(),
            },
            router.closed.child_token(),
            1,
        )
        .unwrap()
}

fn instance() -> Vertx {
    Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap()
}

#[tokio::test]
async fn malformed_envelope_terminates_the_handler() {
    const TYPED: MessageAddress<u32> = MessageAddress::new("typed");
    let vx = instance();
    let bus = vx.event_bus();
    let task = vx
        .spawn_managed(|vertx| async move {
            vertx
                .event_bus()
                .consumer(&TYPED)?
                .handler(|_| -> Result<()> {
                    panic!("malformed messages must never reach the handler")
                })
        })
        .unwrap()
        .await
        .unwrap();
    bus.router()
        .select(TYPED.address(), RouteKind::message::<u32>())
        .unwrap()
        .try_reserve()
        .unwrap()
        .unwrap()
        .send(ErasedEnvelope {
            trace: MessageTrace::new(&bus.router().diagnostics, TYPED.address(), None),
            body: Box::new("wrong type"),
            headers: Headers::new(),
            reply_to: None,
        })
        .unwrap();
    assert!(matches!(
        task.closed().await,
        Err(VertxError::TypeMismatch(_))
    ));
    assert!(bus.router().routes.is_empty());
    vx.close().await.unwrap();
}

#[tokio::test]
async fn request_without_reply_channel_terminates_the_handler() {
    const LOOKUP: RequestAddress<u32, String> = RequestAddress::new("lookup");
    let vx = instance();
    let bus = vx.event_bus();
    let task = vx
        .spawn_managed(|vertx| async move {
            vertx
                .event_bus()
                .consumer(&LOOKUP)?
                .handler(|_| -> Result<()> {
                    panic!("requests without a reply channel must never reach the handler")
                })
        })
        .unwrap()
        .await
        .unwrap();
    bus.router()
        .select(LOOKUP.address(), RouteKind::request::<u32, String>())
        .unwrap()
        .try_reserve()
        .unwrap()
        .unwrap()
        .send(ErasedEnvelope {
            trace: MessageTrace::new(&bus.router().diagnostics, LOOKUP.address(), None),
            body: Box::new(1u32),
            headers: Headers::new(),
            reply_to: None,
        })
        .unwrap();
    assert!(matches!(
        task.closed().await,
        Err(VertxError::Other(message)) if message == "typed request has no reply channel"
    ));
    assert!(bus.router().routes.is_empty());
    vx.close().await.unwrap();
}

#[rstest::rstest]
#[tokio::test]
async fn concurrent_last_unregister_and_new_register_preserve_new_route(bus: EventBus) {
    const RACE: MessageAddress<u32> = MessageAddress::new("race");
    for _ in 0..100 {
        let old = register(&bus, RACE.address(), RouteKind::message::<u32>());
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let b = barrier.clone();
        let dropper = std::thread::spawn(move || {
            b.wait();
            old.subscription.unregister();
        });
        let b = barrier.clone();
        let router = bus.clone();
        let creator = std::thread::spawn(move || {
            b.wait();
            register(&router, RACE.address(), RouteKind::message::<u32>())
        });
        dropper.join().unwrap();
        let mut new = creator.join().unwrap();
        bus.send(&RACE, 42u32).await.unwrap();
        let message = new.rx.recv().await.unwrap();
        assert_eq!(*message.body.downcast::<u32>().unwrap(), 42);
        new.subscription.unregister();
    }
    assert!(bus.router().routes.is_empty());
}

#[rstest::rstest]
#[tokio::test]
async fn unregister_wakes_waiters_after_releasing_the_route_lock(bus: EventBus) {
    const WAKE: MessageAddress<u32> = MessageAddress::new("wake");

    struct Reenter {
        router: Arc<Router>,
        wakes: std::sync::atomic::AtomicUsize,
    }
    impl std::task::Wake for Reenter {
        fn wake(self: Arc<Self>) {
            assert!(!matches!(
                self.router.routes.try_get(WAKE.address()),
                dashmap::try_result::TryResult::Locked
            ));
            self.wakes.fetch_add(1, Ordering::SeqCst);
        }
    }
    let consumer = register(&bus, WAKE.address(), RouteKind::message::<u32>());
    bus.send(&WAKE, 1).await.unwrap();
    let mut sending = std::pin::pin!(bus.send(&WAKE, 2));
    let reenter = Arc::new(Reenter {
        router: bus.router().clone(),
        wakes: std::sync::atomic::AtomicUsize::new(0),
    });
    let waker = std::task::Waker::from(reenter.clone());
    let mut cx = std::task::Context::from_waker(&waker);
    assert!(sending.as_mut().poll(&mut cx).is_pending());
    consumer.subscription.unregister();
    assert!(reenter.wakes.load(Ordering::SeqCst) > 0);
    assert!(matches!(
        sending.as_mut().poll(&mut cx),
        std::task::Poll::Ready(Err(VertxError::ChannelClosed(_)))
    ));
}

#[test]
fn concurrent_close_and_unregister_leave_no_queue_counts() {
    const CLOSE_RACE: MessageAddress<u32> = MessageAddress::new("close-race");
    for _ in 0..100 {
        let bus = bus();
        let consumer = register(&bus, CLOSE_RACE.address(), RouteKind::message::<u32>());
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let gate = barrier.clone();
        let dropper = std::thread::spawn(move || {
            gate.wait();
            consumer.subscription.unregister();
        });
        barrier.wait();
        bus.close();
        dropper.join().unwrap();
        let snapshot = bus.router().diagnostics.snapshot();
        assert_eq!(snapshot.active_consumers, 0);
        assert!(snapshot.queues.is_empty());
    }
}
