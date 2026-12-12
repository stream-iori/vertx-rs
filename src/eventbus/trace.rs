use super::observation::Observations;
use super::route::Router;
use super::{MessageObservation, MessageStage};
use crate::context::Context;
use crate::task::TraceScope;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

pub(super) type MessageTrace = Option<Arc<Trace>>;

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
    pub(super) fn capture(router: &Router, address: &Arc<str>, request: bool) -> MessageTrace {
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
            request,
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
        let source = self.source.as_ref()?;
        let task_id = crate::context::current_task_id();
        let span = tracing::dispatcher::with_default(&source.dispatch, || {
            tracing::debug_span!(parent: &source.span, "message_handler", instance_id = self.instance,
                deployment_id = ctx.deployment_id().as_ref().map(tracing::field::display), context_id = %ctx.id(),
                task_id = task_id.as_ref().map(tracing::field::display))
        });
        Some(TraceScope {
            span,
            dispatch: source.dispatch.clone(),
        })
    }

    pub(super) fn mark_enqueued(&self) {
        if let Some(timing) = &self.timing {
            let _ = timing.enqueued.set(Instant::now());
        }
    }

    pub(super) fn enqueued(&self) {
        if let Some(timing) = &self.timing {
            let wait = timing
                .enqueued
                .get()
                .unwrap()
                .duration_since(timing.created);
            self.record(MessageStage::Enqueued(wait));
        }
    }

    pub(super) fn dequeue(&self) {
        if let Some(timing) = &self.timing {
            self.record(MessageStage::Dequeued(
                timing.enqueued.get().unwrap().elapsed(),
            ));
        }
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
                request: timing.request,
                stage,
            });
        }
    }
}
