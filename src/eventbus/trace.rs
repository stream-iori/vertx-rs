use super::observation::Observations;
use super::route::Router;
use super::{MessageObservation, MessageStage};
use crate::context::Context;
use crate::task::TraceScope;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

pub(super) type MessageTrace = Option<Arc<Trace>>;

// Only requests, message spans and observations need a shared record.
// A log-only delivery can move its Dispatch with the envelope.
pub(super) enum Incoming {
    Dispatch(tracing::Dispatch),
    Shared(Arc<Trace>),
}

impl Incoming {
    pub(super) fn dequeue(&self) {
        if let Self::Shared(trace) = self {
            trace.dequeue();
        }
    }

    pub(super) fn processing(self, ctx: &Context) -> (Option<TraceScope>, MessageTrace) {
        match self {
            Self::Dispatch(dispatch) => {
                let source = TraceScope {
                    dispatch,
                    span: tracing::Span::none(),
                };
                // A reload can enable the handler span after enqueue.
                let scope =
                    if tracing::level_filters::LevelFilter::current() >= tracing::Level::DEBUG {
                        Trace::handler_scope(&source, ctx)
                    } else {
                        source
                    };
                (Some(scope), None)
            }
            Self::Shared(trace) => {
                let scope = trace.processing_scope(ctx);
                (scope, trace.sampled().then_some(trace))
            }
        }
    }
}

pub(super) struct Trace {
    pub id: u64,
    source: Option<TraceScope>,
    instance: u64,
    timing: Option<Timing>,
}

struct Timing {
    request: bool,
    address: Arc<str>,
    sink: Arc<Observations>,
    created: Instant,
    enqueued: OnceLock<Instant>,
}

#[inline]
pub(super) fn has_dispatch() -> bool {
    tracing::dispatcher::get_default(|d| !d.is::<tracing::subscriber::NoSubscriber>())
}

pub(super) fn empty_scope() -> TraceScope {
    TraceScope {
        dispatch: tracing::Dispatch::none(),
        span: tracing::Span::none(),
    }
}

impl Trace {
    #[inline]
    pub(super) fn delivery<T>(
        router: &Router,
        address: &Arc<str>,
        payload: impl FnOnce() -> (T, super::Headers),
    ) -> (super::Message<T>, MessageTrace) {
        let propagate = has_dispatch();
        if !propagate && router.observations.is_none() {
            let (body, headers) = payload();
            return (super::Message::new(body, headers, None), None);
        }
        // Capture the sender and start sampling before a broadcast clones user data.
        let (incoming, observation) = Self::traced(router, address, propagate);
        let (body, headers) = payload();
        (super::Message::new(body, headers, incoming), observation)
    }

    #[cold]
    fn traced(
        router: &Router,
        address: &Arc<str>,
        propagate: bool,
    ) -> (Option<Incoming>, MessageTrace) {
        let sink = router.observations.as_ref().filter(|s| s.sample());
        if sink.is_none() && !propagate {
            return (None, None);
        }
        // Even when DEBUG spans are globally disabled the sending and
        // receiving tasks may have different WARN subscribers.
        if sink.is_none() && tracing::level_filters::LevelFilter::current() < tracing::Level::DEBUG
        {
            let dispatch = tracing::dispatcher::get_default(Clone::clone);
            return (Some(Incoming::Dispatch(dispatch)), None);
        }
        let trace = Self::create(router, address, false, sink.cloned(), propagate);
        let observation = trace.sampled().then(|| trace.clone());
        (Some(Incoming::Shared(trace)), observation)
    }

    pub(super) fn request(router: &Router, address: &Arc<str>) -> MessageTrace {
        // Sampling decides all stages of this delivery once. An application
        // subscriber must still see the sender's context on unsampled messages.
        let sink = router.observations.as_ref().filter(|s| s.sample());
        let propagate = has_dispatch();
        if sink.is_none() && !propagate {
            return None;
        }
        Some(Self::create(
            router,
            address,
            true,
            sink.cloned(),
            propagate,
        ))
    }

    #[cold]
    fn create(
        router: &Router,
        address: &Arc<str>,
        request: bool,
        sink: Option<Arc<Observations>>,
        propagate: bool,
    ) -> Arc<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let request_id = request.then_some(id);
        let instance = router.diagnostics.instance;
        let source = propagate.then(|| TraceScope {
            dispatch: tracing::dispatcher::get_default(Clone::clone),
            span: tracing::debug_span!("message", instance_id = instance, message_id = id, ?request_id, address = %address),
        });
        let timing = sink.map(|sink| Timing {
            request,
            address: address.clone(),
            sink,
            created: Instant::now(),
            enqueued: OnceLock::new(),
        });
        Arc::new(Self {
            id,
            source,
            instance,
            timing,
        })
    }

    pub(super) fn sampled(&self) -> bool {
        self.timing.is_some()
    }

    pub(super) fn processing_scope(&self, ctx: &Context) -> Option<TraceScope> {
        self.source
            .as_ref()
            .map(|source| Self::handler_scope(source, ctx))
    }

    fn handler_scope(source: &TraceScope, ctx: &Context) -> TraceScope {
        let task_id = crate::context::current_task_id();
        let span = tracing::dispatcher::with_default(&source.dispatch, || {
            tracing::debug_span!(parent: &source.span, "message_handler", instance_id = ctx.diagnostics().instance,
                deployment_id = ctx.deployment_id().as_ref().map(tracing::field::display), context_id = %ctx.id(),
                task_id = task_id.as_ref().map(tracing::field::display))
        });
        TraceScope {
            span,
            dispatch: source.dispatch.clone(),
        }
    }

    pub(super) fn mark_enqueued(&self) {
        if let Some(timing) = &self.timing {
            let _ = timing.enqueued.set(Instant::now());
        }
    }

    fn record_queue_time(&self, stage: impl FnOnce(&Timing, Instant) -> MessageStage) {
        let Some(timing) = &self.timing else { return };
        if let Some(&at) = timing.enqueued.get() {
            self.record(stage(timing, at));
        } else {
            timing.sink.lost(1);
        }
    }

    pub(super) fn enqueued(&self) {
        self.record_queue_time(|timing, at| {
            MessageStage::Enqueued(at.duration_since(timing.created))
        });
    }

    pub(super) fn dequeue(&self) {
        self.record_queue_time(|_, at| MessageStage::Dequeued(at.elapsed()));
    }

    pub(super) fn reply(&self, outcome: super::ReplyOutcome) {
        self.record(MessageStage::Reply(outcome));
    }

    pub(super) fn record(&self, stage: MessageStage) {
        if let Some(timing) = &self.timing {
            timing.sink.record(MessageObservation {
                instance_id: self.instance,
                message_id: self.id,
                address: timing.address.clone(),
                is_request: timing.request,
                stage,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{diagnostics::Diagnostics, eventbus::MessageObservationMode, scope::WorkScope};

    #[test]
    fn missing_enqueue_timestamp_only_loses_observations() {
        let diagnostics = Diagnostics::new(1, Default::default());
        let router = Router::new(
            &WorkScope::instance(),
            diagnostics.clone(),
            MessageObservationMode::Full,
        );
        let trace = Trace::create(
            &router,
            &"test".into(),
            false,
            router.observations.clone(),
            false,
        );
        trace.enqueued();
        trace.dequeue();
        assert_eq!(diagnostics.snapshot().dropped_message_observations, 2);
    }
}
