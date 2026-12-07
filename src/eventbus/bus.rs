use super::consumer::ConsumerState;
use super::route::{Router, SubscriptionOwner};
use super::{
    Consumer, ConsumerOptions, Envelope, LocalTransform, MessageAddress, RequestAddress,
    RequestMessage,
};
use crate::context::Context;
use crate::diagnostics::Diagnostics;
use crate::scope::{ResourceOwner, ResourceRegistration, WorkScope};
use crate::{Result, TaskId, VertxError};
use std::any::TypeId;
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
    /// Configures a one-way consumer with a mailbox capacity of 256.
    /// Calling `handler` or `handler_local` registers
    /// the route in the current managed Context.
    ///
    /// ```compile_fail,E0308
    /// use vertx_rs::EventBus;
    /// fn register_without_address_type(bus: &EventBus) {
    ///     let _ = bus.consumer("numbers");
    /// }
    /// ```
    pub fn consumer<T: Send + 'static, In: LocalTransform<Output = T>>(
        &self,
        address: &MessageAddress<'_, T, In>,
    ) -> Result<Consumer<Envelope<T>>> {
        self.consumer_with(address, ConsumerOptions::default())
    }

    /// Configures a one-way consumer with an explicit mailbox capacity.
    /// A capacity outside `1..=Semaphore::MAX_PERMITS` returns `InvalidOptions`.
    pub fn consumer_with<T: Send + 'static, In: LocalTransform<Output = T>>(
        &self,
        address: &MessageAddress<'_, T, In>,
        options: ConsumerOptions,
    ) -> Result<Consumer<Envelope<T>>> {
        Consumer::new(self, address.address(), address.protocol(), options)
    }

    /// Configures a request consumer with a mailbox capacity of 256.
    /// Calling `handler` or `handler_local` registers
    /// the route in the current managed Context.
    ///
    /// ```compile_fail,E0308
    /// use vertx_rs::{EventBus, MessageAddress};
    /// const NEWS: MessageAddress<u32> = MessageAddress::new("news");
    /// fn wrong_consumer(bus: &EventBus) {
    ///     let _ = bus.request_consumer(&NEWS);
    /// }
    /// ```
    pub fn request_consumer<Req, Resp, In, Out>(
        &self,
        address: &RequestAddress<'_, Req, Resp, In, Out>,
    ) -> Result<Consumer<RequestMessage<Req, Resp>>>
    where
        Req: Send + 'static,
        Resp: Send + 'static,
        In: LocalTransform<Output = Req>,
        Out: LocalTransform<Input = Resp>,
    {
        self.request_consumer_with(address, ConsumerOptions::default())
    }

    /// Configures a request consumer with an explicit mailbox capacity.
    /// A capacity outside `1..=Semaphore::MAX_PERMITS` returns `InvalidOptions`.
    pub fn request_consumer_with<Req, Resp, In, Out>(
        &self,
        address: &RequestAddress<'_, Req, Resp, In, Out>,
        options: ConsumerOptions,
    ) -> Result<Consumer<RequestMessage<Req, Resp>>>
    where
        Req: Send + 'static,
        Resp: Send + 'static,
        In: LocalTransform<Output = Req>,
        Out: LocalTransform<Input = Resp>,
    {
        Consumer::new(self, address.address(), address.protocol(), options)
    }

    pub(super) fn handler_context(&self) -> Result<Context> {
        self.ensure_open()?;
        Context::current()
            .filter(|ctx| Arc::ptr_eq(ctx.instance_event_bus().router(), &self.router))
            .ok_or(VertxError::ContextMismatch)
    }

    pub(super) fn register_consumer<M: Send + 'static>(
        &self,
        context: &Context,
        task_id: TaskId,
        address: &str,
        protocol: TypeId,
        capacity: usize,
    ) -> Result<ConsumerState<M>> {
        let scope = context.scope();
        let metadata = SubscriptionOwner {
            context_id: context.id(),
            deployment_id: context.deployment_id(),
            task_id,
        };
        let registration = scope.with_admission(|mut admission| {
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
            Ok(registration)
        })?;
        let consumer = ConsumerState::new(registration, ResourceOwner::new(context.id(), scope));
        // A global close can cancel before it acquires the router's admission lock.
        self.ensure_open()?;
        Ok(consumer)
    }
}
