//! Route lifecycle, reentrant wakeups and admission accounting.

use super::{Registration, Router, SubscriptionOwner};
use crate::diagnostics::Diagnostics;
use crate::scope::WorkScope;
use crate::{ContextId, EventBus, MessageAddress, TaskId, VertxError, eventbus::Message};
use std::sync::Arc;
use std::sync::atomic::Ordering;

#[rstest::fixture]
fn event_bus() -> EventBus {
    EventBus::new(
        &WorkScope::instance(),
        Diagnostics::new(0, Default::default()),
        Default::default(),
    )
}

fn register(event_bus: &EventBus, address: &str) -> Registration<Message<u32>> {
    let router = event_bus.router();
    router
        .register(
            address,
            MessageAddress::<u32>::new(address).protocol(),
            SubscriptionOwner {
                context_id: ContextId(0),
                stopping: Default::default(),
                deployment_id: None,
                task: crate::eventbus::queue::ConsumerTask::Handler {
                    id: TaskId::next(),
                    serial: true,
                },
            },
            router.closed.child_token(),
            1,
        )
        .unwrap()
}

#[rstest::rstest]
#[tokio::test]
async fn concurrent_last_unregister_and_new_register_preserve_new_route(event_bus: EventBus) {
    const RACE: MessageAddress<u32> = MessageAddress::new("race");
    for _ in 0..100 {
        let old = register(&event_bus, RACE.address());
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let b = barrier.clone();
        let dropper = std::thread::spawn(move || {
            b.wait();
            old.subscription.unregister();
        });
        let b = barrier.clone();
        let router = event_bus.clone();
        let creator = std::thread::spawn(move || {
            b.wait();
            register(&router, RACE.address())
        });
        dropper.join().unwrap();
        let mut new = creator.join().unwrap();
        event_bus.send(&RACE, 42u32).await.unwrap();
        let message = new.rx.recv().await.unwrap();
        assert_eq!(message.into_body(), 42);
        new.subscription.unregister();
    }
    assert!(event_bus.router().routes.is_empty());
}

#[rstest::rstest]
#[tokio::test]
async fn unregister_wakes_waiters_after_releasing_the_route_lock(event_bus: EventBus) {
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
    let consumer = register(&event_bus, WAKE.address());
    event_bus.send(&WAKE, 1).await.unwrap();
    let mut sending = std::pin::pin!(event_bus.send(&WAKE, 2));
    let reenter = Arc::new(Reenter {
        router: event_bus.router().clone(),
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
        let event_bus = event_bus();
        let consumer = register(&event_bus, CLOSE_RACE.address());
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let gate = barrier.clone();
        let dropper = std::thread::spawn(move || {
            gate.wait();
            consumer.subscription.unregister();
        });
        barrier.wait();
        event_bus.close();
        dropper.join().unwrap();
        let snapshot = event_bus.router().diagnostics.snapshot();
        assert_eq!(snapshot.active_consumers, 0);
        assert!(snapshot.queues.is_empty());
    }
}

#[rstest::rstest]
#[test]
fn a_cached_target_is_revoked_even_if_another_sender_retains_it(event_bus: EventBus) {
    const INPUT: MessageAddress<u32> = MessageAddress::new("reuse");
    let route = event_bus.router();
    let select = || {
        route
            .select::<Message<u32>>(INPUT.address(), INPUT.protocol())
            .unwrap()
    };
    let first = register(&event_bus, INPUT.address());
    let cached = select();
    // A hit must not consult the locked map. Check the cache key separately
    // so the test never waits on a lock it owns.
    super::LAST.with(|slot| {
        let slot = slot.borrow();
        let entry = slot.as_ref().unwrap();
        assert_eq!(entry.instance, route.identity);
        assert_eq!(entry.protocol, INPUT.protocol());
        assert_eq!(&*entry.address, INPUT.address());
        assert!(entry.target.upgrade().is_some());
    });
    let second = register(&event_bus, INPUT.address());
    assert!(!cached.state.sole.load(Ordering::Acquire));
    assert!(Arc::ptr_eq(&cached, &select()));
    assert!(!Arc::ptr_eq(&cached, &select()));
    first.subscription.unregister();
    assert!(!Arc::ptr_eq(&cached, &select()));
    second.subscription.unregister();
    let replacement = register(&event_bus, INPUT.address());
    assert!(!Arc::ptr_eq(&cached, &select()));
    replacement.subscription.unregister();
}

#[tokio::test]
async fn poisoned_route_admission_rejects_subscriptions_and_reports_at_close() {
    use crate::{MessageAddress, Vertx, VertxError};
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let bus = vertx.event_bus();
    let router = bus.router();
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = router.admission.write().unwrap();
        panic!("injected route failure");
    }));
    struct Subscribe;
    impl crate::Verticle for Subscribe {
        async fn start(&mut self, ctx: &crate::EventLoopContext) -> crate::Result<()> {
            let _inbox = ctx
                .vertx()
                .event_bus()
                .receiver(&MessageAddress::<u32>::new("poison"))?;
            Ok(())
        }
    }
    let result = vertx.deploy(Subscribe).await;
    assert!(matches!(
        result,
        Err(VertxError::LockPoisoned {
            component: "event_bus_routes"
        })
    ));
    assert!(
        matches!(vertx.close().await, Err(VertxError::CleanupFailed(errors)) if
        matches!(errors.as_slice(), [VertxError::LockPoisoned {component: "event_bus_routes"}]))
    );
}
