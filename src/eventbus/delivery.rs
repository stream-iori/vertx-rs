use super::envelope::{self, ErasedEnvelope, MessageTrace};
use super::queue::QueueSender;
use super::route::RouteKind;
use super::{
    DeliveryOptions, EventBus, Headers, MessageAddress, RequestAddress, RequestOptions,
    ResponseMessage,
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

impl EventBus {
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
        let address = address.address();
        let senders = self.router().subscribers::<T>(address)?;
        let headers = options.into_headers();
        let diagnostics = &self.router().diagnostics;
        let mut report = PublishReport::default();
        for sender in senders {
            let Ok(reservation) = sender.try_reserve() else {
                report.dropped += 1;
                continue;
            };
            // Clone is user code. The slot is ready and the route lock is released.
            let envelope = ErasedEnvelope {
                trace: MessageTrace::new(diagnostics, address, None),
                body: Box::new(body.clone()),
                headers: headers.clone(),
                reply_to: None,
            };
            if reservation.send(envelope).is_ok() {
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

    /// Selects one consumer round-robin and awaits queue capacity.
    /// Success means enqueued, not processed. Cancelling does not retract queued
    /// messages; close/consumer removal unblocks capacity waits.
    pub async fn send<T: Send + 'static>(
        &self,
        address: &MessageAddress<'_, T>,
        body: T,
    ) -> Result<()> {
        self.send_with(address, body, DeliveryOptions::new()).await
    }
    /// Sends with headers using [`Self::send`] semantics.
    pub async fn send_with<T: Send + 'static>(
        &self,
        address: &MessageAddress<'_, T>,
        body: T,
        options: DeliveryOptions,
    ) -> Result<()> {
        let (sender, envelope) = self.prepare(
            address.address(),
            RouteKind::message::<T>(),
            body,
            options.into_headers(),
            None,
            None,
        )?;
        sender.send(envelope).await
    }

    /// Attempts immediate admission to one consumer.
    /// Distinguishes `QueueFull`, `ChannelClosed`, `NoConsumer` and `TypeMismatch`.
    pub fn try_send<T: Send + 'static>(
        &self,
        address: &MessageAddress<'_, T>,
        body: T,
    ) -> Result<()> {
        self.try_send_with(address, body, DeliveryOptions::new())
    }
    /// Attempts immediate admission with headers; see [`Self::try_send`].
    pub fn try_send_with<T: Send + 'static>(
        &self,
        address: &MessageAddress<'_, T>,
        body: T,
        options: DeliveryOptions,
    ) -> Result<()> {
        let (sender, envelope) = self.prepare(
            address.address(),
            RouteKind::message::<T>(),
            body,
            options.into_headers(),
            None,
            None,
        )?;
        sender.try_reserve()?.send(envelope)
    }

    /// Waits for a typed reply; one default 30-second timeout covers admission and reply.
    /// Timeout/cancellation does not retract a queued message; late replies return
    /// `ReplyClosed`. Business failures remain `RecipientFailure`.
    /// The [`RequestAddress`] supplies the request and reply types.
    ///
    /// ```compile_fail,E0308
    /// use vertx_rs::{EventBus, Result};
    ///
    /// async fn request_without_address_type(bus: &EventBus) {
    ///     let _: Result<u32> = bus.request("numbers", ()).await;
    /// }
    /// ```
    pub async fn request<Req: Send + 'static, Resp: Send + 'static>(
        &self,
        address: &RequestAddress<'_, Req, Resp>,
        body: Req,
    ) -> Result<Resp> {
        self.request_with(address, body, RequestOptions::new())
            .await
    }
    /// Requests a typed body with headers and a timeout covering queueing plus reply.
    /// Reply headers are discarded; use [`Self::request_message_with`] to retain them.
    pub async fn request_with<Req: Send + 'static, Resp: Send + 'static>(
        &self,
        address: &RequestAddress<'_, Req, Resp>,
        body: Req,
        options: RequestOptions,
    ) -> Result<Resp> {
        Ok(self
            .request_message_with(address, body, options)
            .await?
            .into_body())
    }
    /// Requests a response with headers using the default 30-second timeout.
    /// The deadline includes queue admission; queued messages are not retracted.
    pub async fn request_message<Req: Send + 'static, Resp: Send + 'static>(
        &self,
        address: &RequestAddress<'_, Req, Resp>,
        body: Req,
    ) -> Result<ResponseMessage<Resp>> {
        self.request_message_with(address, body, RequestOptions::new())
            .await
    }
    /// Requests a full response with explicit headers and timeout.
    /// The timeout covers admission and reply; lifecycle, routing, reply, type and
    /// recipient failures retain their distinct error variants.
    pub async fn request_message_with<Req: Send + 'static, Resp: Send + 'static>(
        &self,
        address: &RequestAddress<'_, Req, Resp>,
        body: Req,
        options: RequestOptions,
    ) -> Result<ResponseMessage<Resp>> {
        let address = address.address();
        let request_id = envelope::next_message_id();
        let timeout = options.timeout();
        let request = self.request_reply(request_id, address, body, options.into_headers());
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

    async fn request_reply<Req: Send + 'static, Resp: Send + 'static>(
        &self,
        request_id: u64,
        address: &str,
        body: Req,
        headers: Headers,
    ) -> Result<ResponseMessage<Resp>> {
        let (reply_to, reply) = oneshot::channel();
        let (sender, envelope) = self.prepare(
            address,
            RouteKind::request::<Req, Resp>(),
            body,
            headers,
            Some(reply_to),
            Some(request_id),
        )?;
        sender.send(envelope).await?;
        let response = tokio::select! { biased;
            _ = self.router().closed.cancelled() => return Err(VertxError::VertxClosed),
            result = reply => result.map_err(|_| VertxError::ReplyClosed)??,
        };
        response.trace.reply("received");
        response.into_response(address)
    }

    fn prepare<T: Send + 'static>(
        &self,
        address: &str,
        kind: RouteKind,
        body: T,
        headers: Headers,
        reply_to: Option<oneshot::Sender<Result<ErasedEnvelope>>>,
        request_id: Option<u64>,
    ) -> Result<(QueueSender, ErasedEnvelope)> {
        let sender = self.router().select(address, kind)?;
        let envelope = ErasedEnvelope {
            trace: MessageTrace::new(&self.router().diagnostics, address, request_id),
            body: Box::new(body),
            headers,
            reply_to,
        };
        Ok((sender, envelope))
    }
}
