use super::Receiver;
use super::envelope::Extract;
use super::queue::ConsumerTask;
use super::route::{Router, SubscriptionOwner};
use super::{ConsumerBuilder, ConsumerOptions, Message, MessageAddress, Request, RequestAddress};
use crate::context::Context;
use crate::diagnostics::Diagnostics;
use crate::scope::{ResourceOwner, ResourceRegistration, WorkScope};
use crate::{CallbackOutput, Result};
use std::any::TypeId;
use std::sync::Arc;

/// Shareable sending side. Register handlers on EventLoopContext or WorkerContext.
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
        tracing: super::MessageObservationMode,
    ) -> Self {
        Self {
            router: Arc::new(Router::new(scope, diagnostics, tracing)),
        }
    }

    pub(crate) fn take_message_observer(&self) -> Option<super::MessageObservationReceiver> {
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
    ($context:ty $(, $send:ident)?) => {
        impl $context {
            /// Registers a one-way handler and returns its active subscription.
            /// The callback can return a result directly or through a future.
            /// Messages run serially by default. Worker handlers and their futures
            /// must be Send. EventLoop handlers can capture thread-local state.
            pub fn on_message<T, Output, Mode>(
                &self,
                address: &MessageAddress<'_, T>,
                callback: impl FnMut(Message<T>) -> Output $(+ $send)? + 'static,
            ) -> Result<super::Subscription>
            where
                T: Send + 'static,
                Output: CallbackOutput<(), Mode>,
                Output::Future: 'static $(+ $send)?,
            {
                self.consumer_builder(address)?.register(callback)
            }

            /// Registers a one-way handler with explicit queue capacity and concurrency.
            pub fn on_message_with_options<T, Output, Mode>(
                &self,
                address: &MessageAddress<'_, T>,
                options: ConsumerOptions,
                callback: impl FnMut(Message<T>) -> Output $(+ $send)? + 'static,
            ) -> Result<super::Subscription>
            where
                T: Send + 'static,
                Output: CallbackOutput<(), Mode>,
                Output::Future: 'static $(+ $send)?,
            {
                self.consumer_builder_with_options(address, options)?.register(callback)
            }

            /// Registers a serial handler for explicit replies, failures or deferred replies.
            /// Use [`Self::respond`] for automatic replies from a body-only callback.
            pub fn on_request<Q, R, Output, Mode>(
                &self,
                address: &RequestAddress<'_, Q, R>,
                callback: impl FnMut(Request<Q, R>) -> Output $(+ $send)? + 'static,
            ) -> Result<super::Subscription>
            where
                Q: Send + 'static,
                R: Send + 'static,
                Output: CallbackOutput<(), Mode>,
                Output::Future: 'static $(+ $send)?,
            {
                self.request_consumer_builder(address)?.register(callback)
            }

            /// Registers an explicit reply handler with custom queue capacity and concurrency.
            pub fn on_request_with_options<Q, R, Output, Mode>(
                &self,
                address: &RequestAddress<'_, Q, R>,
                options: ConsumerOptions,
                callback: impl FnMut(Request<Q, R>) -> Output $(+ $send)? + 'static,
            ) -> Result<super::Subscription>
            where
                Q: Send + 'static,
                R: Send + 'static,
                Output: CallbackOutput<(), Mode>,
                Output::Future: 'static $(+ $send)?,
            {
                self.request_consumer_builder_with_options(address, options)?.register(callback)
            }

            /// Configures a one-way consumer with a mailbox capacity of 256.
            /// Call `register` on this same Context when ready to receive messages.
            ///
            /// ```compile_fail,E0308
            /// use vertx_rs::EventLoopContext;
            /// fn register_without_address_type(bus: &EventLoopContext) {
            ///     let _ = bus.consumer_builder("numbers");
            /// }
            /// ```
            pub fn consumer_builder<T: Send + 'static>(
                &self,
                address: &MessageAddress<'_, T>,
            ) -> Result<ConsumerBuilder<Message<T>, Self>> {
                self.consumer_builder_with_options(address, ConsumerOptions::default())
            }

            /// Configures a one-way consumer with an explicit mailbox capacity.
            /// A capacity outside `1..=Semaphore::MAX_PERMITS` returns `InvalidOptions`.
            pub fn consumer_builder_with_options<T: Send + 'static>(
                &self,
                address: &MessageAddress<'_, T>,
                options: ConsumerOptions,
            ) -> Result<ConsumerBuilder<Message<T>, Self>> {
                ConsumerBuilder::new(
                    &self.ctx,
                    address.address(),
                    address.protocol(),
                    options,
                    Message::take_trace,
                )
            }

            /// Configures a request consumer with a mailbox capacity of 256.
            /// Call `register` on this same Context when ready to receive messages.
            ///
            /// ```compile_fail,E0308
            /// use vertx_rs::{EventLoopContext, eventbus::MessageAddress};
            /// const NEWS: MessageAddress<u32> = MessageAddress::new("news");
            /// fn wrong_consumer(bus: &EventLoopContext) {
            ///     let _ = bus.request_consumer_builder(&NEWS);
            /// }
            /// ```
            pub fn request_consumer_builder<Req, Resp>(
                &self,
                address: &RequestAddress<'_, Req, Resp>,
            ) -> Result<ConsumerBuilder<Request<Req, Resp>, Self>>
            where
                Req: Send + 'static,
                Resp: Send + 'static,
            {
                self.request_consumer_builder_with_options(address, ConsumerOptions::default())
            }

            /// Configures a request consumer with an explicit mailbox capacity.
            /// A capacity outside `1..=Semaphore::MAX_PERMITS` returns `InvalidOptions`.
            pub fn request_consumer_builder_with_options<Req, Resp>(
                &self,
                address: &RequestAddress<'_, Req, Resp>,
                options: ConsumerOptions,
            ) -> Result<ConsumerBuilder<Request<Req, Resp>, Self>>
            where
                Req: Send + 'static,
                Resp: Send + 'static,
            {
                ConsumerBuilder::new(
                    &self.ctx,
                    address.address(),
                    address.protocol(),
                    options,
                    Request::take_trace,
                )
            }

            /// Registers a service that returns the reply body, including typed domain errors.
            /// Local handlers can capture non-Send state. Worker handlers and their futures must be Send.
            /// If the requester has left, a late reply is counted and the service continues.
            pub fn respond<Q, R, F, Fut>(
                &self,
                address: &RequestAddress<'_, Q, R>,
                f: F,
            ) -> Result<super::Subscription>
            where
                Q: Send + 'static,
                R: Send + 'static,
                F: FnMut(Q) -> Fut $(+ $send)? + 'static,
                Fut: Future<Output = R> $(+ $send)? + 'static,
            {
                self.respond_with_options(address, ConsumerOptions::default(), f)
            }

            /// Automatically replies using explicit mailbox and concurrency settings.
            pub fn respond_with_options<Q, R, F, Fut>(
                &self,
                address: &RequestAddress<'_, Q, R>,
                options: ConsumerOptions,
                mut f: F,
            ) -> Result<super::Subscription>
            where
                Q: Send + 'static,
                R: Send + 'static,
                F: FnMut(Q) -> Fut $(+ $send)? + 'static,
                Fut: Future<Output = R> $(+ $send)? + 'static,
            {
                self.on_request_with_options(address, options, move |req| automatic(req, &mut f))
            }

            /// Registers a single-reader mailbox on the current Context with capacity 256.
            pub fn subscribe<T: Send + 'static>(
                &self,
                address: &MessageAddress<'_, T>,
            ) -> Result<Receiver<Message<T>>> {
                self.subscribe_with_capacity(address, ConsumerOptions::default().queue_capacity())
            }

            /// Registers a mailbox with an explicit positive bound on queued messages.
            pub fn subscribe_with_capacity<T: Send + 'static>(
                &self,
                address: &MessageAddress<'_, T>,
                capacity: usize,
            ) -> Result<Receiver<Message<T>>> {
                self.open_receiver(
                    address.address(),
                    address.protocol(),
                    capacity,
                    Message::take_trace,
                )
            }

            /// Receives requests for explicit, possibly deferred replies on the current Context.
            pub fn subscribe_requests<Q: Send + 'static, R: Send + 'static>(
                &self,
                address: &RequestAddress<'_, Q, R>,
            ) -> Result<Receiver<Request<Q, R>>> {
                self.subscribe_requests_with_capacity(address, ConsumerOptions::default().queue_capacity())
            }

            /// Registers a single-reader request mailbox with the specified capacity.
            pub fn subscribe_requests_with_capacity<Q: Send + 'static, R: Send + 'static>(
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
                ConsumerOptions::new().with_queue_capacity(capacity).validate()?;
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

registrations!(crate::EventLoopContext);
registrations!(crate::WorkerContext, Send);
