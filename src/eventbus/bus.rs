use super::Receiver;
use super::envelope::Extract;
use super::queue::ConsumerTask;
use super::route::{Router, SubscriptionOwner};
use super::{Consumer, ConsumerOptions, Envelope, MessageAddress, Request, RequestAddress};
use crate::Result;
use crate::context::Context;
use crate::diagnostics::Diagnostics;
use crate::scope::{ResourceOwner, ResourceRegistration, WorkScope};
use std::any::TypeId;
use std::sync::Arc;

/// Shareable sending side. Register handlers on LocalContext or WorkerContext.
///
/// ```compile_fail,E0599
/// fn invalid(bus: &vertx_rs::eventbus::EventBus) {
///     bus.subscribe(&vertx_rs::eventbus::MessageAddress::<u8>::new("news"));
/// }
/// ```
///
/// Share a type contract through
/// [`super::MessageAddress`] and [`super::RequestAddress`].
#[derive(Clone)]
pub struct EventBus {
    router: Arc<Router>,
}
impl EventBus {
    pub(crate) fn new(
        scope: &WorkScope,
        diagnostics: Arc<Diagnostics>,
        tracing: super::MessageTracing,
    ) -> Self {
        Self {
            router: Arc::new(Router::new(scope, diagnostics, tracing)),
        }
    }
    pub(crate) fn take_message_traces(&self) -> Option<super::MessageTraceReceiver> {
        self.router.reader.lock().unwrap().take()
    }
    pub(crate) fn finish_traces(&self) {
        if let Some(sink) = &self.router.observations {
            sink.close();
        }
    }
    pub(crate) fn ensure_open(&self) -> Result<()> {
        self.router.ensure_open()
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
        extract: Extract<M>,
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
            extract,
        );
        // A global close can cancel before it acquires the router's admission lock.
        self.ensure_open()?;
        Ok(consumer)
    }
}

fn automatic<Q, R: Send + 'static, F: FnMut(Q) -> Fut, Fut: Future<Output = R>>(
    request: Request<Q, R>,
    handler: &mut F,
) -> impl Future<Output = Result<()>> + use<Q, R, F, Fut> {
    let (body, _, reply) = request.into_parts();
    let output = handler(body);
    async move { reply.automatic(output.await) }
}

macro_rules! registrations {
    ($context:ty) => {
        impl $context {
            /// Configures a one-way consumer with a mailbox capacity of 256.
            /// Calling `handler` registers
            /// the route in the current managed Context.
            ///
            /// ```compile_fail,E0308
            /// use vertx_rs::LocalContext;
            /// fn register_without_address_type(bus: &LocalContext) {
            ///     let _ = bus.consumer("numbers");
            /// }
            /// ```
            pub fn consumer<T: Send + 'static>(
                &self,
                address: &MessageAddress<'_, T>,
            ) -> Result<Consumer<Envelope<T>, Self>> {
                self.consumer_with(address, ConsumerOptions::default())
            }

            /// Configures a one-way consumer with an explicit mailbox capacity.
            /// A capacity outside `1..=Semaphore::MAX_PERMITS` returns `InvalidOptions`.
            pub fn consumer_with<T: Send + 'static>(
                &self,
                address: &MessageAddress<'_, T>,
                options: ConsumerOptions,
            ) -> Result<Consumer<Envelope<T>, Self>> {
                Consumer::new(
                    &self.ctx,
                    address.address(),
                    address.protocol(),
                    options,
                    Envelope::take_trace,
                )
            }

            /// Configures a request consumer with a mailbox capacity of 256.
            /// Calling `handler` registers
            /// the route in the current managed Context.
            ///
            /// ```compile_fail,E0308
            /// use vertx_rs::{LocalContext, eventbus::MessageAddress};
            /// const NEWS: MessageAddress<u32> = MessageAddress::new("news");
            /// fn wrong_consumer(bus: &LocalContext) {
            ///     let _ = bus.request_consumer(&NEWS);
            /// }
            /// ```
            pub fn request_consumer<Req, Resp>(
                &self,
                address: &RequestAddress<'_, Req, Resp>,
            ) -> Result<Consumer<Request<Req, Resp>, Self>>
            where
                Req: Send + 'static,
                Resp: Send + 'static,
            {
                self.request_consumer_with(address, ConsumerOptions::default())
            }

            /// Configures a request consumer with an explicit mailbox capacity.
            /// A capacity outside `1..=Semaphore::MAX_PERMITS` returns `InvalidOptions`.
            pub fn request_consumer_with<Req, Resp>(
                &self,
                address: &RequestAddress<'_, Req, Resp>,
                options: ConsumerOptions,
            ) -> Result<Consumer<Request<Req, Resp>, Self>>
            where
                Req: Send + 'static,
                Resp: Send + 'static,
            {
                Consumer::new(
                    &self.ctx,
                    address.address(),
                    address.protocol(),
                    options,
                    Request::take_trace,
                )
            }

            /// Registers a single-reader mailbox on the current Context with capacity 256.
            pub fn subscribe<T: Send + 'static>(
                &self,
                address: &MessageAddress<'_, T>,
            ) -> Result<Receiver<Envelope<T>>> {
                self.subscribe_with(address, ConsumerOptions::default().capacity())
            }

            /// Registers a mailbox with an explicit positive bound on queued messages.
            pub fn subscribe_with<T: Send + 'static>(
                &self,
                address: &MessageAddress<'_, T>,
                capacity: usize,
            ) -> Result<Receiver<Envelope<T>>> {
                self.open_receiver(
                    address.address(),
                    address.protocol(),
                    capacity,
                    Envelope::take_trace,
                )
            }

            /// Receives requests for explicit, possibly deferred replies on the current Context.
            pub fn serve<Q: Send + 'static, R: Send + 'static>(
                &self,
                address: &RequestAddress<'_, Q, R>,
            ) -> Result<Receiver<Request<Q, R>>> {
                self.serve_with(address, ConsumerOptions::default().capacity())
            }

            /// Registers a single-reader request mailbox with the specified capacity.
            pub fn serve_with<Q: Send + 'static, R: Send + 'static>(
                &self,
                address: &RequestAddress<'_, Q, R>,
                capacity: usize,
            ) -> Result<Receiver<Request<Q, R>>> {
                self.open_receiver(
                    address.address(),
                    address.protocol(),
                    capacity,
                    Request::take_trace,
                )
            }

            fn open_receiver<M: Send + 'static>(
                &self,
                address: &str,
                protocol: TypeId,
                capacity: usize,
                extract: Extract<M>,
            ) -> Result<Receiver<M>> {
                ConsumerOptions::new().with_capacity(capacity).validate()?;
                self.ctx.check_current()?;
                self.ctx.instance_event_bus().register_consumer(
                    &self.ctx,
                    ConsumerTask::Pull,
                    address,
                    protocol,
                    capacity,
                    extract,
                )
            }
        }
    };
}
registrations!(crate::LocalContext);
registrations!(crate::WorkerContext);

impl crate::WorkerContext {
    /// Registers a service that returns the reply body, including typed domain errors.
    /// If the requester has left, a late reply is counted and the service continues.
    pub fn respond<Q, R, F, Fut>(
        &self,
        address: &RequestAddress<'_, Q, R>,
        f: F,
    ) -> Result<super::Subscription>
    where
        Q: Send + 'static,
        R: Send + 'static,
        F: FnMut(Q) -> Fut + Send + 'static,
        Fut: Future<Output = R> + Send + 'static,
    {
        self.respond_with(address, ConsumerOptions::default(), f)
    }

    /// Automatically replies using explicit mailbox and concurrency settings.
    pub fn respond_with<Q, R, F, Fut>(
        &self,
        address: &RequestAddress<'_, Q, R>,
        options: ConsumerOptions,
        mut f: F,
    ) -> Result<super::Subscription>
    where
        Q: Send + 'static,
        R: Send + 'static,
        F: FnMut(Q) -> Fut + Send + 'static,
        Fut: Future<Output = R> + Send + 'static,
    {
        self.request_consumer_with(address, options)?
            .handler(move |req| automatic(req, &mut f))
    }
}
impl crate::LocalContext {
    /// Registers an automatic responder that may capture non-Send EventLoop state.
    pub fn respond<Q, R, F, Fut>(
        &self,
        address: &RequestAddress<'_, Q, R>,
        f: F,
    ) -> Result<super::Subscription>
    where
        Q: Send + 'static,
        R: Send + 'static,
        F: FnMut(Q) -> Fut + 'static,
        Fut: Future<Output = R> + 'static,
    {
        self.respond_with(address, ConsumerOptions::default(), f)
    }

    /// Registers a local automatic responder with explicit settings.
    pub fn respond_with<Q, R, F, Fut>(
        &self,
        address: &RequestAddress<'_, Q, R>,
        options: ConsumerOptions,
        mut f: F,
    ) -> Result<super::Subscription>
    where
        Q: Send + 'static,
        R: Send + 'static,
        F: FnMut(Q) -> Fut + 'static,
        Fut: Future<Output = R> + 'static,
    {
        self.request_consumer_with(address, options)?
            .handler(move |req| automatic(req, &mut f))
    }
}
