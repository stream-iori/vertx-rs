use super::consumer::ConsumerState;
use super::route::{RouteKind, Router, SubscriptionOwner};
use super::{ConsumerOptions, ConsumerTarget};
use crate::context::Context;
use crate::diagnostics::Diagnostics;
use crate::scope::{ResourceOwner, ResourceRegistration, WorkScope};
use crate::{Result, TaskId, VertxError};
use std::sync::Arc;

/// Local typed address router. Handlers inherit the managed scope in which
/// they start. Send awaits capacity. Publish drops deliveries on full queues.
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
    /// Configures a consumer with a mailbox capacity of 256 and serial processing.
    /// A [`super::RequestAddress`] selects a [`super::RequestConsumer`] with
    /// a fixed reply type. A [`super::MessageAddress`] selects a [`super::Consumer`].
    /// Calling [`super::Consumer::handler`], [`super::Consumer::handler_local`] or the
    /// corresponding request methods registers the route in the
    /// current managed Context and checks it for type or protocol conflicts.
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
    /// Configures mailbox capacity. A capacity outside
    /// `1..=Semaphore::MAX_PERMITS` returns `InvalidOptions`.
    pub fn consumer_with<C>(
        &self,
        address: impl ConsumerTarget<C>,
        options: ConsumerOptions,
    ) -> Result<C> {
        address.configure(self, options)
    }

    pub(super) fn handler_context(&self) -> Result<Context> {
        self.ensure_open()?;
        Context::current()
            .filter(|ctx| Arc::ptr_eq(ctx.instance_event_bus().router(), &self.router))
            .ok_or(VertxError::ContextMismatch)
    }

    pub(super) fn register_consumer(
        &self,
        context: &Context,
        task_id: TaskId,
        address: &str,
        kind: RouteKind,
        capacity: usize,
    ) -> Result<ConsumerState> {
        let scope = context.scope();
        let metadata = SubscriptionOwner {
            context_id: context.id(),
            deployment_id: context.deployment_id(),
            task_id,
        };
        let registration = scope.with_admission(|mut admission| {
            let registration = self.router.register(
                address,
                kind,
                metadata,
                scope.cancel.child_token(),
                capacity,
            )?;
            admission.register_resource(
                registration.subscription.id,
                ResourceRegistration::Subscription(registration.subscription.clone()),
            );
            Ok(registration)
        })?;
        let consumer = ConsumerState::new(registration, ResourceOwner::new(context.id(), scope));
        // A global close can cancel before it acquires the router's admission lock.
        self.ensure_open()?;
        Ok(consumer)
    }
}
