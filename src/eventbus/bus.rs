use super::Receiver;
use super::queue::ConsumerTask;
use super::route::{Router, SubscriptionOwner};
use crate::Result;
use crate::context::Context;
use crate::diagnostics::Diagnostics;
use crate::scope::{ResourceOwner, ResourceRegistration, WorkScope};
use std::any::TypeId;
use std::sync::Arc;

/// One shared bus per Vertx instance. Clones can send from any thread.
///
/// Consumer registration binds to the current managed Context of this instance.
/// Outside that Context, registration returns [`crate::VertxError::ContextMismatch`].
/// Use [`Self::consumer`] with [`super::ConsumerBuilder::register`] for callbacks.
/// Both callback and future must be Send, even on an EventLoop.
/// Use [`EventLoopBus::consumer`] for non-Send handlers.
///
/// Share a type contract through
/// [`super::MessageAddress`] and [`super::RequestAddress`].
#[derive(Clone)]
pub struct EventBus {
    router: Arc<Router>,
}

impl EventBus {
    pub(crate) fn new(scope: &WorkScope, diagnostics: Arc<Diagnostics>) -> Self {
        Self {
            router: Arc::new(Router::new(scope, diagnostics)),
        }
    }

    pub(crate) fn ensure_open(&self) -> Result<()> {
        self.router.ensure_open()
    }

    pub(crate) fn is_poisoned(&self) -> bool {
        self.router.is_poisoned()
    }

    pub(crate) fn close(&self) {
        self.router.close();
    }

    #[inline]
    pub(super) fn router(&self) -> &Arc<Router> {
        &self.router
    }

    pub(super) fn register_consumer<M: Send + 'static>(
        &self,
        context: &Context,
        task: ConsumerTask,
        address: &str,
        protocol: TypeId,
        capacity: usize,
    ) -> Result<Receiver<M>> {
        let scope = context.scope();
        let metadata = SubscriptionOwner {
            context_id: context.id(),
            stopping: scope.stopping.clone(),
            deployment_id: context.deployment_id(),
            task,
        };
        let (registration, tracked) = scope.with_admission(|mut admission| {
            let registration = self.router.register(
                address,
                protocol,
                metadata,
                scope.cancel.child_token(),
                capacity,
            )?;
            admission.register_resource(
                registration.subscription.id,
                ResourceRegistration::Subscription(registration.subscription.clone()),
            );
            // Handlers already have a tracked task. For manual receivers, track
            // only the live inbox, never the possibly escaped public handle.
            let tracked = matches!(task, ConsumerTask::Pull).then(|| admission.track());
            Ok((registration, tracked))
        })?;
        let consumer = Receiver::new(
            registration,
            ResourceOwner::new(context.id(), scope),
            tracked,
        );
        // A global close can cancel before it acquires the router's admission lock.
        self.ensure_open()?;
        Ok(consumer)
    }
}

/// The shared bus with an EventLoop-only [`consumer`](Self::consumer) entry point.
///
/// Obtain it from [`crate::EventLoopContext::event_bus`]. Clones share the same
/// [`EventBus`] and can send from any thread, even after the source deployment stops.
/// Dropping a handle leaves subscriptions intact. Dereferencing to `&EventBus`
/// selects the shared API, whose callback registrations require Send.
#[derive(Clone)]
pub struct EventLoopBus(EventBus);

impl EventLoopBus {
    pub(crate) fn new(bus: EventBus) -> Self {
        Self(bus)
    }
}

impl std::ops::Deref for EventLoopBus {
    type Target = EventBus;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
