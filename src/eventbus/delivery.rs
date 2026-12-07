use super::envelope::{self, MessageTrace, Queued};
use super::{
    DeliveryOptions, Envelope, EventBus, Headers, LocalTransform, MessageAddress, RequestAddress,
    RequestMessage, RequestOptions, ResponseMessage,
};
use crate::context::current_task_id;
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
    pub fn publish<T: Clone + Send + 'static, In: LocalTransform<Output = T>>(
        &self,
        address: &MessageAddress<'_, T, In>,
        body: In::Input,
    ) -> Result<PublishReport> {
        self.publish_with(address, body, DeliveryOptions::new())
    }
    /// Broadcasts with headers using the same drop policy as [`Self::publish`].
    pub fn publish_with<T: Clone + Send + 'static, In: LocalTransform<Output = T>>(
        &self,
        address: &MessageAddress<'_, T, In>,
        body: In::Input,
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
        let mut source = Some(body);
        let mut converted = None;
        for sender in senders {
            let Ok(Some(reservation)) = sender.try_reserve() else {
                report.dropped += 1;
                continue;
            };
            // Transform and clone only after admission, outside the route lock.
            if let Some(source) = source.take() {
                converted = Some(In::transform(source)?);
            }
            let body = converted.as_ref().expect("broadcast source was converted");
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
    pub async fn send<T: Send + 'static, In: LocalTransform<Output = T>>(
        &self,
        address: &MessageAddress<'_, T, In>,
        body: In::Input,
    ) -> Result<()> {
        self.send_with(address, body, DeliveryOptions::new()).await
    }
    /// Waits for admission with headers using [`Self::send`] semantics.
    pub async fn send_with<T: Send + 'static, In: LocalTransform<Output = T>>(
        &self,
        address: &MessageAddress<'_, T, In>,
        body: In::Input,
        options: DeliveryOptions,
    ) -> Result<()> {
        let protocol = address.protocol();
        let address = address.address();
        let sender = self.router().select::<Envelope<T>>(address, protocol)?;
        let trace = MessageTrace::new(&self.router().diagnostics, address, None);
        let reservation = if current_task_id() == Some(sender.consumer_task_id) {
            // Only this task can drain its mailbox, after the handler returns.
            sender.try_reserve()?.ok_or(VertxError::WouldDeadlock)?
        } else {
            sender.reserve().await?
        };
        reservation.send(Queued {
            trace,
            message: Envelope::new(In::transform(body)?, options.into_headers()),
        })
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
    pub async fn request<Req, Resp, In, Out>(
        &self,
        address: &RequestAddress<'_, Req, Resp, In, Out>,
        body: In::Input,
    ) -> Result<Out::Output>
    where
        Req: Send + 'static,
        Resp: Send + 'static,
        In: LocalTransform<Output = Req>,
        Out: LocalTransform<Input = Resp>,
    {
        self.request_with(address, body, RequestOptions::new())
            .await
    }
    /// Requests a typed body with headers and a timeout covering queueing plus reply.
    /// Reply headers are discarded; use [`Self::request_message_with`] to retain them.
    pub async fn request_with<Req, Resp, In, Out>(
        &self,
        address: &RequestAddress<'_, Req, Resp, In, Out>,
        body: In::Input,
        options: RequestOptions,
    ) -> Result<Out::Output>
    where
        Req: Send + 'static,
        Resp: Send + 'static,
        In: LocalTransform<Output = Req>,
        Out: LocalTransform<Input = Resp>,
    {
        Ok(self
            .request_message_with(address, body, options)
            .await?
            .into_body())
    }
    /// Requests a response with headers using the default 30-second timeout.
    /// The deadline includes queue admission; queued messages are not retracted.
    pub async fn request_message<Req, Resp, In, Out>(
        &self,
        address: &RequestAddress<'_, Req, Resp, In, Out>,
        body: In::Input,
    ) -> Result<ResponseMessage<Out::Output>>
    where
        Req: Send + 'static,
        Resp: Send + 'static,
        In: LocalTransform<Output = Req>,
        Out: LocalTransform<Input = Resp>,
    {
        self.request_message_with(address, body, RequestOptions::new())
            .await
    }
    /// Requests a full response with explicit headers and timeout.
    /// The timeout covers admission and reply; lifecycle, routing, reply, type and
    /// recipient failures retain their distinct error variants.
    pub async fn request_message_with<Req, Resp, In, Out>(
        &self,
        address: &RequestAddress<'_, Req, Resp, In, Out>,
        body: In::Input,
        options: RequestOptions,
    ) -> Result<ResponseMessage<Out::Output>>
    where
        Req: Send + 'static,
        Resp: Send + 'static,
        In: LocalTransform<Output = Req>,
        Out: LocalTransform<Input = Resp>,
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

    async fn request_reply<Req, Resp, In, Out>(
        &self,
        request_id: u64,
        address: &RequestAddress<'_, Req, Resp, In, Out>,
        body: In::Input,
        headers: Headers,
    ) -> Result<ResponseMessage<Out::Output>>
    where
        Req: Send + 'static,
        Resp: Send + 'static,
        In: LocalTransform<Output = Req>,
        Out: LocalTransform<Input = Resp>,
    {
        let protocol = address.protocol();
        let address = address.address();
        let sender = self
            .router()
            .select::<RequestMessage<Req, Resp>>(address, protocol)?;
        let trace = MessageTrace::new(&self.router().diagnostics, address, Some(request_id));
        let reservation = sender.reserve().await?;
        let body = In::transform(body)?;
        let (reply_to, reply) = oneshot::channel();
        reservation.send(Queued {
            message: RequestMessage::new(Envelope::new(body, headers), reply_to, trace.clone()),
            trace: trace.clone(),
        })?;
        let response = tokio::select! { biased;
            _ = self.router().closed.cancelled() => return Err(VertxError::VertxClosed),
            result = reply => result.map_err(|_| VertxError::ReplyClosed)??,
        };
        trace.reply("received");
        let (body, headers) = response.into_parts();
        Ok(ResponseMessage::new(Out::transform(body)?, headers))
    }
}
