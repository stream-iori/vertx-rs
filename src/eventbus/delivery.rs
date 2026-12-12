use super::envelope::{self, MessageTrace, Queued};
use super::{
    DeliveryOptions, Envelope, EventBus, Headers, MessageAddress, Request, RequestAddress,
    RequestOptions, ResponseMessage,
};
use crate::{Result, VertxError};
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

impl EventBus {
    /// Attempts one round-robin delivery without waiting or rerouting on failure.
    pub fn try_send<T: Send + 'static>(
        &self,
        address: &MessageAddress<'_, T>,
        body: T,
    ) -> std::result::Result<(), TrySendError<T>> {
        let router = self.router();
        let result = match router.select::<Envelope<T>>(address.address(), address.protocol()) {
            Err(VertxError::NoConsumer(_)) => Err(TrySendError::NoConsumer(body)),
            Err(VertxError::TypeMismatch(_)) => Err(TrySendError::TypeMismatch(body)),
            Err(_) => Err(TrySendError::Closed(body)),
            Ok(sender) => match sender.try_reserve() {
                Err(_) => Err(TrySendError::Closed(body)),
                Ok(None) => Err(TrySendError::Full(body)),
                Ok(Some(reservation)) => reservation
                    .send_recover(Queued {
                        trace: MessageTrace::new(&router.diagnostics, address.address(), None),
                        message: Envelope::new(body, Headers::new()),
                    })
                    .map_err(|(_, message)| TrySendError::Closed(message.into_body())),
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
        self.publish_with(address, body, DeliveryOptions::new())
    }
    /// Broadcasts with headers using the same drop policy as [`Self::publish`].
    pub fn publish_with<T: Clone + Send + 'static>(
        &self,
        address: &MessageAddress<'_, T>,
        body: T,
        options: DeliveryOptions,
    ) -> Result<PublishReport> {
        let protocol = address.protocol();
        let address = address.address();
        let senders = self
            .router()
            .subscribers::<Envelope<T>>(address, protocol)?;
        let headers = options.into_headers();
        let diagnostics = &self.router().diagnostics;
        let mut report = PublishReport::default();
        for sender in senders {
            let Ok(Some(reservation)) = sender.try_reserve() else {
                report.dropped += 1;
                continue;
            };
            let queued = Queued {
                trace: MessageTrace::new(diagnostics, address, None),
                message: Envelope::new(body.clone(), headers.clone()),
            };
            if reservation.send(queued).is_ok() {
                report.enqueued += 1;
            } else {
                report.dropped += 1;
            }
        }
        if report.dropped > 0 && diagnostics.options.enabled {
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

    /// Selects one consumer round-robin and waits for space in that mailbox.
    /// Success confirms admission to the mailbox. Use [`Self::request`] for a reply.
    /// Sending to the current subscription requires an immediately available slot.
    /// A full mailbox in that case returns [`VertxError::WouldDeadlock`].
    /// Dropping a pending send releases its place among waiting senders.
    /// Use `tokio::time::timeout` to limit how long to wait for admission.
    pub async fn send<T: Send + 'static>(
        &self,
        address: &MessageAddress<'_, T>,
        body: T,
    ) -> Result<()> {
        self.send_with(address, body, DeliveryOptions::new()).await
    }
    /// Waits for admission with headers using [`Self::send`] semantics.
    pub async fn send_with<T: Send + 'static>(
        &self,
        address: &MessageAddress<'_, T>,
        body: T,
        options: DeliveryOptions,
    ) -> Result<()> {
        let protocol = address.protocol();
        let address = address.address();
        let sender = self.router().select::<Envelope<T>>(address, protocol)?;
        let trace = MessageTrace::new(&self.router().diagnostics, address, None);
        let reservation = if sender.waits_for_self(false) {
            // Only this task can drain its mailbox, after the handler returns.
            sender.try_reserve()?.ok_or(VertxError::WouldDeadlock)?
        } else {
            sender.reserve().await?
        };
        reservation.send(Queued {
            trace,
            message: Envelope::new(body, options.into_headers()),
        })
    }

    /// Waits for a typed reply; one default 30-second timeout covers admission and reply.
    /// Timeout/cancellation does not retract a queued message; late replies return
    /// `ReplyClosed`. Business failures remain `RecipientFailure`.
    /// The [`RequestAddress`] supplies the request and reply types.
    /// Selecting the calling serial handler returns [`VertxError::WouldDeadlock`]
    /// before enqueue. Cycles across subscriptions still require a timeout.
    ///
    /// ```compile_fail,E0308
    /// use vertx_rs::{EventBus, Result};
    ///
    /// async fn request_without_address_type(bus: &EventBus) {
    ///     let _: Result<u32> = bus.request("numbers", ()).await;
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
        self.request_with(address, body, RequestOptions::new())
            .await
    }
    /// Requests a typed body with headers and a timeout covering queueing plus reply.
    /// Reply headers are discarded; use [`Self::request_message_with`] to retain them.
    pub async fn request_with<Req, Resp>(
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
            .request_message_with(address, body, options)
            .await?
            .into_body())
    }
    /// Requests a response with headers using the default 30-second timeout.
    /// The deadline includes queue admission; queued messages are not retracted.
    pub async fn request_message<Req, Resp>(
        &self,
        address: &RequestAddress<'_, Req, Resp>,
        body: Req,
    ) -> Result<ResponseMessage<Resp>>
    where
        Req: Send + 'static,
        Resp: Send + 'static,
    {
        self.request_message_with(address, body, RequestOptions::new())
            .await
    }
    /// Requests a full response with explicit headers and timeout.
    /// The timeout covers admission and reply; lifecycle, routing, reply, type and
    /// recipient failures retain their distinct error variants.
    pub async fn request_message_with<Req, Resp>(
        &self,
        address: &RequestAddress<'_, Req, Resp>,
        body: Req,
        options: RequestOptions,
    ) -> Result<ResponseMessage<Resp>>
    where
        Req: Send + 'static,
        Resp: Send + 'static,
    {
        let request_id = envelope::next_message_id();
        let timeout = options.timeout();
        let request = self.request_reply(request_id, address, body, options.into_headers());
        let address = address.address();
        tokio::time::timeout(timeout, request).await.map_err(|_| {
            let diagnostics = &self.router().diagnostics;
            diagnostics.timeout();
            if diagnostics.options.enabled {
                tracing::warn!(
                    instance_id = diagnostics.instance,
                    address,
                    request_id,
                    error_kind = "timeout",
                    ?timeout,
                    "request timed out"
                );
            }
            VertxError::Timeout(timeout)
        })?
    }

    async fn request_reply<Req, Resp>(
        &self,
        request_id: u64,
        address: &RequestAddress<'_, Req, Resp>,
        body: Req,
        headers: Headers,
    ) -> Result<ResponseMessage<Resp>>
    where
        Req: Send + 'static,
        Resp: Send + 'static,
    {
        let protocol = address.protocol();
        let address = address.address();
        let sender = self
            .router()
            .select::<Request<Req, Resp>>(address, protocol)?;
        if sender.waits_for_self(true) {
            return Err(VertxError::WouldDeadlock);
        }
        let trace = MessageTrace::new(&self.router().diagnostics, address, Some(request_id));
        let reservation = sender.reserve().await?;
        let (reply_to, reply) = oneshot::channel();
        reservation.send(Queued {
            message: Request::new(
                Envelope::new(body, headers),
                reply_to,
                trace.clone(),
                self.router().diagnostics.clone(),
            ),
            trace: trace.clone(),
        })?;
        let response = tokio::select! { biased;
            _ = self.router().closed.cancelled() => return Err(VertxError::VertxClosed),
            result = reply => result.map_err(|_| VertxError::ReplyClosed)??,
        };
        trace.reply("received");
        Ok(response)
    }
}
