use super::consumer::ConsumerState;
use super::route::{RouteKind, Router, SubscriptionOwner};
use super::{ConsumerOptions, ConsumerTarget};
use crate::Result;
use crate::context::Context;
use crate::diagnostics::Diagnostics;
use crate::scope::{ResourceOwner, ResourceRegistration, WorkScope};
use std::sync::Arc;

/// Local typed address router. Consumers registered within managed execution
/// of this instance inherit that scope. Send awaits capacity; publish drops on
/// full queues.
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
    pub(crate) fn close(&self) {
        self.router.close();
    }
    pub(super) fn router(&self) -> &Arc<Router> {
        &self.router
    }
    /// Immediately registers a consumer with capacity 256. A live
    /// address with a conflicting type or protocol returns `TypeMismatch`.
    /// Registration uses this instance's current managed scope when present.
    /// A [`super::RequestAddress`] selects a [`super::RequestConsumer`] with
    /// a fixed reply type. A [`super::MessageAddress`] selects a [`super::Consumer`].
    /// Either consumer owns its registration and unregisters on drop.
    /// Use [`super::Consumer::handler`] or [`super::RequestConsumer::handler`]
    /// to start a managed handler in the Context that registered it.
    ///
    /// ```compile_fail,E0277
    /// use vertx_rs::{Consumer, EventBus};
    ///
    /// fn register_without_address_type(bus: &EventBus) {
    ///     let _ = bus.consumer::<Consumer<u32>>("numbers");
    /// }
    /// ```
    pub fn consumer<C>(&self, address: impl ConsumerTarget<C>) -> Result<C> {
        self.consumer_with(address, ConsumerOptions::default())
    }
    /// Registers with capacity in `1..=Semaphore::MAX_PERMITS`, measured in messages.
    /// Invalid capacity returns `InvalidOptions`. Registration rejects closed scopes
    /// or instances and is atomic with scope admission; see [`Self::consumer`].
    pub fn consumer_with<C>(
        &self,
        address: impl ConsumerTarget<C>,
        options: ConsumerOptions,
    ) -> Result<C> {
        address.register(self, options)
    }

    pub(super) fn register_consumer(
        &self,
        address: &str,
        options: ConsumerOptions,
        kind: RouteKind,
    ) -> Result<ConsumerState> {
        options.validate()?;
        self.ensure_open()?;
        let context = Context::current()
            .filter(|ctx| Arc::ptr_eq(&ctx.instance_event_bus().router, &self.router));
        let cancel = context
            .as_ref()
            .map(|ctx| ctx.scope().cancel.clone())
            .unwrap_or_else(|| self.router.closed.clone())
            .child_token();
        let metadata = context.as_ref().map(|ctx| SubscriptionOwner {
            context_id: ctx.id(),
            deployment_id: ctx.deployment_id(),
        });
        let register = || {
            self.router
                .register(address, kind, metadata, cancel, options.capacity())
        };
        let (registration, owner) = match context {
            Some(ctx) => {
                let scope = ctx.scope();
                let registration = scope.with_admission(|mut admission| {
                    let registration = register()?;
                    admission.register_resource(
                        registration.subscription.id,
                        ResourceRegistration::Subscription(registration.subscription.clone()),
                    );
                    Ok(registration)
                })?;
                (registration, Some(ResourceOwner::new(ctx.id(), scope)))
            }
            None => (register()?, None),
        };
        let consumer = ConsumerState::new(registration, owner);
        // A global close can cancel before it acquires the router's admission lock.
        self.ensure_open()?;
        Ok(consumer)
    }
}
