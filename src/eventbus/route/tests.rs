//! Route lifecycle, reentrant wakeups and admission accounting.

use super::{Registration, Router, SubscriptionOwner};
use crate::diagnostics::Diagnostics;
use crate::scope::WorkScope;
use crate::{ContextId, EventBus, MessageAddress, TaskId, VertxError, eventbus::Envelope};
use std::sync::Arc;
use std::sync::atomic::Ordering;

#[rstest::fixture]
fn bus() -> EventBus {
    EventBus::new(
        &WorkScope::instance(),
        Diagnostics::new(0, Default::default()),
    )
}

fn register(bus: &EventBus, address: &str) -> Registration<Envelope<u32>> {
    let router = bus.router();
    router
        .register(
            address,
            MessageAddress::<u32>::new(address).protocol(),
            SubscriptionOwner {
                context_id: ContextId(0),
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
async fn concurrent_last_unregister_and_new_register_preserve_new_route(bus: EventBus) {
    const RACE: MessageAddress<u32> = MessageAddress::new("race");
    for _ in 0..100 {
        let old = register(&bus, RACE.address());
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
            register(&router, RACE.address())
        });
        dropper.join().unwrap();
        let mut new = creator.join().unwrap();
        bus.send(&RACE, 42u32).await.unwrap();
        let message = new.rx.recv().await.unwrap();
        assert_eq!(message.message.into_body(), 42);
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
    let consumer = register(&bus, WAKE.address());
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
        let consumer = register(&bus, CLOSE_RACE.address());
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
