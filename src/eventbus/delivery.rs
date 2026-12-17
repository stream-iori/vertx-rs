use super::queue::{OwnedReservation, QueueSender};
use super::trace::Trace;
use super::{
    DeliveryOptions, EventBus, Headers, Message, MessageAddress, Request, RequestAddress,
    RequestOptions, Response,
};
use crate::{Result, VertxError};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use tokio::sync::oneshot;

/// Per-call admission counts for a best-effort broadcast.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PublishReport {
    /// Deliveries enqueued for selected subscribers.
    pub enqueued: usize,
    /// Selected deliveries that could not be enqueued.
    pub dropped: usize,
}

/// A rejected immediate delivery. Every variant returns the original value.
#[derive(Debug, thiserror::Error)]
pub enum TrySendError<T> {
    /// The selected mailbox has no capacity.
    #[error("mailbox full")]
    Full(T),
    /// No subscription exists at this address.
    #[error("no consumer")]
    NoConsumer(T),
    /// A different protocol is registered at the same name.
    #[error("address type mismatch")]
    TypeMismatch(T),
    /// The selected subscription or the instance closed.
    #[error("mailbox closed")]
    Closed(T),
}

impl<T> TrySendError<T> {
    /// Recovers the value for retry or alternate processing.
    pub fn into_inner(self) -> T {
        match self {
            Self::Full(v) | Self::NoConsumer(v) | Self::TypeMismatch(v) | Self::Closed(v) => v,
        }
    }
}

/// Reusable typed destination with per-sender delivery defaults.
/// Clones share the address, keep independent defaults and never pin a subscription.
/// Sending always observes the current routing table.
#[must_use = "use send, try_send or reserve to deliver a message"]
pub struct Sender<T> {
    event_bus: EventBus,
    address: Arc<str>,
    first: Weak<QueueSender<Message<T>>>,
    options: DeliveryOptions,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        Self {
            event_bus: self.event_bus.clone(),
            address: self.address.clone(),
            first: self.first.clone(),
            options: self.options.clone(),
        }
    }
}

impl<T: Send + 'static> Sender<T> {
    /// Returns the configured address.
    pub fn address(&self) -> &str {
        &self.address
    }

    /// Appends a default header, retaining earlier values for the same key.
    pub fn with_header(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.options = self.options.with_header(key, value);
        self
    }

    /// Replaces all default headers.
    pub fn with_headers(mut self, headers: impl Into<Headers>) -> Self {
        self.options = self.options.with_headers(headers);
        self
    }

    /// Replaces all delivery defaults for this sender.
    pub fn with_options(mut self, options: DeliveryOptions) -> Self {
        self.options = options;
        self
    }

    fn select(&self) -> Result<Arc<QueueSender<Message<T>>>> {
        if let Some(sender) = self.first.upgrade()
            && sender.state.sole.load(Ordering::Acquire)
        {
            self.event_bus.ensure_open()?;
            return Ok(sender);
        }
        self.event_bus.router().select(
            &self.address,
            MessageAddress::<T>::new(&self.address).protocol(),
        )
    }

    /// Reserves one slot before constructing a message. Cancelling the wait
    /// or dropping the permit releases capacity. The permit keeps the selected
    /// route and a snapshot of this sender's defaults.
    pub async fn reserve(&self) -> Result<SendPermit<T>> {
        let slot = self.select()?.reserve_owned().await?;
        Ok(SendPermit {
            event_bus: self.event_bus.clone(),
            slot,
            options: self.options.clone(),
        })
    }

    /// Waits for one slot at the selected subscription and sends with the defaults.
    pub async fn send(&self, body: T) -> Result<()> {
        self.send_with_options(body, self.options.clone()).await
    }

    /// Replaces the defaults for this delivery only. Empty options clear all headers.
    pub async fn send_with_options(&self, body: T, options: DeliveryOptions) -> Result<()> {
        self.event_bus.deliver(self.select()?, body, options).await
    }

    /// Attempts one delivery with the defaults and returns the original body on failure.
    pub fn try_send(&self, body: T) -> std::result::Result<(), TrySendError<T>> {
        self.event_bus
            .try_deliver(self.select(), body, self.options.headers())
    }
}

/// One owned mailbox slot returned by [`Sender::reserve`].
/// Stopping the subscription invalidates the permit without waiting for it.
#[must_use = "dropping the permit releases the reserved slot"]
pub struct SendPermit<T> {
    event_bus: EventBus,
    slot: OwnedReservation<Message<T>>,
    options: DeliveryOptions,
}

impl<T: Send + 'static> SendPermit<T> {
    /// Sends with the reserved defaults and the tracing context active at send time.
    /// A closed route is never rerouted.
    pub fn send(self, body: T) -> Result<()> {
        let (message, trace) =
            Trace::delivery(self.event_bus.router(), self.slot.address(), || {
                (body, self.options.into_headers())
            });
        self.slot.send(message, &trace)
    }

    /// Replaces all reserved defaults for this delivery, even for empty options.
    pub fn send_with_options(mut self, body: T, options: DeliveryOptions) -> Result<()> {
        self.options = options;
        self.send(body)
    }
}

impl EventBus {
    /// Binds a reusable typed address without requiring a live subscription.
    /// A newly registered or rebound destination is resolved on the next send.
    pub fn sender<T: Send + 'static>(&self, address: &MessageAddress<'_, T>) -> Sender<T> {
        Sender {
            event_bus: self.clone(),
            address: address.address().into(),
            first: self.router().bind(address.address(), address.protocol()),
            options: DeliveryOptions::new(),
        }
    }

    /// Selects one consumer round-robin and waits for space in that mailbox.
    /// Success confirms admission to the mailbox. Use [`Self::request`] for a reply.
    /// Sending to the current subscription requires an immediately available slot.
    /// A full mailbox in that case returns [`VertxError::WouldDeadlock`].
    /// Dropping a pending send releases its place among waiting senders.
    /// Use `tokio::time::timeout` to limit how long to wait for admission.
    #[inline]
    pub async fn send<T: Send + 'static>(
        &self,
        address: &MessageAddress<'_, T>,
        body: T,
    ) -> Result<()> {
        let sender = self
            .router()
            .select(address.address(), address.protocol())?;
        self.deliver(sender, body, DeliveryOptions::new()).await
    }

    /// Waits for admission with headers using [`Self::send`] semantics.
    #[inline]
    pub async fn send_with_options<T: Send + 'static>(
        &self,
        address: &MessageAddress<'_, T>,
        body: T,
        options: DeliveryOptions,
    ) -> Result<()> {
        let protocol = address.protocol();
        let address = address.address();
        let sender = self.router().select::<Message<T>>(address, protocol)?;
        self.deliver(sender, body, options).await
    }

    #[inline]
    async fn deliver<T: Send + 'static>(
        &self,
        sender: Arc<QueueSender<Message<T>>>,
        body: T,
        options: DeliveryOptions,
    ) -> Result<()> {
        let (message, trace) = Trace::delivery(self.router(), &sender.address, || {
            (body, options.into_headers())
        });
        tokio::task::consume_budget().await;
        sender.send(message, &trace).await
    }

    /// Attempts one round-robin delivery without waiting or rerouting on failure.
    pub fn try_send<T: Send + 'static>(
        &self,
        address: &MessageAddress<'_, T>,
        body: T,
    ) -> std::result::Result<(), TrySendError<T>> {
        self.try_deliver(
            self.router().select(address.address(), address.protocol()),
            body,
            &Headers::new(),
        )
    }

    fn try_deliver<T: Send + 'static>(
        &self,
        target: Result<Arc<QueueSender<Message<T>>>>,
        body: T,
        headers: &Headers,
    ) -> std::result::Result<(), TrySendError<T>> {
        let router = self.router();
        let result = match target {
            Err(VertxError::NoConsumer(_)) => Err(TrySendError::NoConsumer(body)),
            Err(VertxError::TypeMismatch(_)) => Err(TrySendError::TypeMismatch(body)),
            Err(_) => Err(TrySendError::Closed(body)),
            Ok(sender) => match sender.try_reserve() {
                Err(_) => Err(TrySendError::Closed(body)),
                Ok(None) => Err(TrySendError::Full(body)),
                Ok(Some(reservation)) => {
                    let (message, trace) =
                        Trace::delivery(router, &sender.address, || (body, headers.clone()));
                    reservation
                        .send_recover(message, &trace)
                        .map_err(|message| TrySendError::Closed(message.into_body()))
                }
            },
        };
        if result.is_err() {
            router.diagnostics.rejected_send();
        }
        result
    }

    /// Attempts delivery to all subscribers; full-queue deliveries are dropped.
    /// Success does not confirm business processing. Each message is cloned only
    /// after admission; routing and lifecycle errors are returned. An address
    /// with no subscribers produces a report with both counts at zero.
    pub fn publish<T: Clone + Send + 'static>(
        &self,
        address: &MessageAddress<'_, T>,
        body: T,
    ) -> Result<PublishReport> {
        self.publish_with_options(address, body, DeliveryOptions::new())
    }

    /// Broadcasts with headers using the same drop policy as [`Self::publish`].
    pub fn publish_with_options<T: Clone + Send + 'static>(
        &self,
        address: &MessageAddress<'_, T>,
        body: T,
        options: DeliveryOptions,
    ) -> Result<PublishReport> {
        let protocol = address.protocol();
        let address = address.address();
        let senders = self.router().subscribers::<Message<T>>(address, protocol)?;
        let mut headers = options.into_headers();
        let count = senders.len();
        let diagnostics = &self.router().diagnostics;
        let mut report = PublishReport::default();
        for (index, sender) in senders.into_iter().enumerate() {
            let Ok(Some(reservation)) = sender.try_reserve() else {
                report.dropped += 1;
                continue;
            };
            let (message, trace) = Trace::delivery(self.router(), &sender.address, || {
                // Clone only after admission. The last target can own the original headers.
                let body = body.clone();
                let headers = if index + 1 == count {
                    std::mem::take(&mut headers)
                } else {
                    headers.clone()
                };
                (body, headers)
            });
            if reservation.send(message, &trace).is_ok() {
                report.enqueued += 1;
            } else {
                report.dropped += 1;
            }
        }
        if report.dropped > 0 && diagnostics.options.enabled() {
            diagnostics.dropped(report.dropped);
            tracing::warn!(
                instance_id = diagnostics.instance,
                address,
                dropped = report.dropped,
                "broadcast delivery dropped"
            );
        }
        Ok(report)
    }

    /// Waits for a typed reply; one default 30-second timeout covers admission and reply.
    /// Timeout/cancellation does not retract a queued message; late replies return
    /// `ReplyClosed`. Business failures remain `RequestRejected`.
    /// The [`RequestAddress`] supplies the request and reply types.
    /// Selecting the calling serial handler returns [`VertxError::WouldDeadlock`]
    /// before enqueue. Cycles across subscriptions still require a timeout.
    ///
    /// ```compile_fail,E0308
    /// use vertx_rs::{eventbus::EventBus, Result};
    ///
    /// async fn request_without_address_type(event_bus: &EventBus) {
    ///     let _: Result<u32> = event_bus.request("numbers", ()).await;
    /// }
    /// ```
    pub async fn request<Req, Resp>(
        &self,
        address: &RequestAddress<'_, Req, Resp>,
        body: Req,
    ) -> Result<Resp>
    where
        Req: Send + 'static,
        Resp: Send + 'static,
    {
        self.request_with_options(address, body, RequestOptions::new())
            .await
    }

    /// Requests a typed body with headers and a timeout covering queueing plus reply.
    /// Reply headers are discarded; use [`Self::request_full_with_options`] to retain them.
    pub async fn request_with_options<Req, Resp>(
        &self,
        address: &RequestAddress<'_, Req, Resp>,
        body: Req,
        options: RequestOptions,
    ) -> Result<Resp>
    where
        Req: Send + 'static,
        Resp: Send + 'static,
    {
        Ok(self
            .request_full_with_options(address, body, options)
            .await?
            .into_body())
    }

    /// Requests a response with headers using the default 30-second timeout.
    /// The deadline includes queue admission; queued messages are not retracted.
    pub async fn request_full<Req, Resp>(
        &self,
        address: &RequestAddress<'_, Req, Resp>,
        body: Req,
    ) -> Result<Response<Resp>>
    where
        Req: Send + 'static,
        Resp: Send + 'static,
    {
        self.request_full_with_options(address, body, RequestOptions::new())
            .await
    }

    /// Requests a full response with explicit headers and timeout.
    /// The timeout covers admission and reply; lifecycle, routing, reply, type and
    /// recipient failures retain their distinct error variants.
    pub async fn request_full_with_options<Req, Resp>(
        &self,
        address: &RequestAddress<'_, Req, Resp>,
        body: Req,
        options: RequestOptions,
    ) -> Result<Response<Resp>>
    where
        Req: Send + 'static,
        Resp: Send + 'static,
    {
        let timeout = options.timeout();
        let mut request_id = None;
        let request = async {
            let sender = self
                .router()
                .select::<Request<Req, Resp>>(address.address(), address.protocol())?;
            if sender.waits_for_self(true) {
                return Err(VertxError::WouldDeadlock);
            }
            let trace = Trace::request(self.router(), &sender.address);
            request_id = trace.as_ref().map(|t| t.id);
            let reservation = sender.reserve().await?;
            let (reply_to, reply) = oneshot::channel();
            let message = Request::new(
                Message::new(body, options.into_headers(), None),
                reply_to,
                trace.clone(),
                self.router().diagnostics.clone(),
            );
            reservation.send(message, &trace)?;
            drop(sender);
            let response = {
                let _waiting = self.router().diagnostics.wait_for_reply();
                tokio::select! { biased;
                    _ = self.router().closed.cancelled() => return Err(VertxError::VertxClosed),
                    result = reply => result.map_err(|_| VertxError::ReplyClosed)??,
                }
            };
            if let Some(trace) = trace {
                trace.reply(super::ReplyOutcome::Received);
            }
            Ok(response)
        };
        let result = tokio::time::timeout(timeout, request).await;
        let address = address.address();
        result.map_err(|_| {
            let diagnostics = &self.router().diagnostics;
            diagnostics.timeout();
            if diagnostics.options.enabled() {
                tracing::warn!(
                    instance_id = diagnostics.instance,
                    address,
                    request_id,
                    error_kind = "request_timeout",
                    ?timeout,
                    "request timed out"
                );
            }
            VertxError::RequestTimeout(timeout)
        })?
    }
}
