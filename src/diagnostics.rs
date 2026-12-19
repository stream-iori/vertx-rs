//! Failure reporting and read-only sampling. Snapshots are not globally transactional.

pub use crate::{
    context::{ContextId, ErrorPhase, ErrorSource, ExceptionEvent},
    eventloop::EventLoopId,
    execution_info::{ExecutionInfo, ExecutorThread},
    threading_model::ThreadingModel,
};
mod blocked_thread_checker;
mod failure;
mod options;
mod queue;
mod snapshot;
mod task;
mod thread;

pub(crate) use blocked_thread_checker::BlockedThreadChecker;
pub use failure::{ErrorTrace, Failure, abort_on_panic};
pub(crate) use failure::{
    catch_future, catch_panic, install_panic_hook, panic_error, resume_panic, thread_entry,
};
pub use options::DiagnosticsOptions;
pub(crate) use queue::QueueStats;
pub use snapshot::{
    AffinityStatus, DeploymentSnapshot, DiagnosticsSnapshot, EventLoopAffinity, QueueSnapshot,
    TaskSnapshot, ThreadSnapshot,
};
pub(crate) use task::TaskRecord;

use crate::deployment::{DeploymentName, DeploymentScope};
use crate::{DeploymentId, TaskId};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::io::Write;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

// Lifecycle events must never prevent stop, error delivery or thread joins.
// Run only the log emission here, after updating state and releasing locks.
pub(crate) fn lifecycle_log(emit: impl FnOnce()) {
    if let Err(error) = catch_panic(emit)
        && let Some(trace) = error.trace()
    {
        // A failing subscriber cannot report its own failure.
        let _ = writeln!(
            std::io::stderr(),
            "logging panic at {}\n{trace}",
            trace.location
        );
    }
}

// A process without a subscriber still needs the original stack. Do not
// include the application message in framework logs.
pub(crate) fn log_trace(error: &crate::VertxError) -> Option<&ErrorTrace> {
    let trace = error.trace()?;
    if tracing::dispatcher::get_default(|d| d.is::<tracing::subscriber::NoSubscriber>()) {
        let _ = writeln!(
            std::io::stderr(),
            "{} at {}\nstack backtrace:\n{}",
            error.kind(),
            trace.location,
            trace
        );
    }
    Some(trace)
}

pub(crate) fn log_drop_failure(error: crate::VertxError, reason: &'static str) {
    lifecycle_log(|| {
        let trace = log_trace(&error);
        tracing::error!(
            error_kind = error.kind(),
            location = trace.map(|t| t.location.as_str()),
            backtrace = trace.map(tracing::field::display),
            "{reason}"
        )
    });
}

/// Lifecycle phase of a deployment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeploymentStage {
    /// Registered for startup and awaiting executor dispatch.
    Queued,
    /// Constructing the verticle or running its start callback.
    Starting,
    /// The deployment's start callback completed successfully.
    Running,
    /// Draining tasks, children, or blocking work during teardown.
    Quiescing,
    /// Running the stop callback.
    Stopping,
    /// The deployment ended and its snapshot record was removed.
    Stopped,
}

impl DeploymentStage {
    /// Returns the phase name used in logs.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Quiescing => "quiescing",
            Self::Stopping => "stopping",
            Self::Stopped => "stopped",
        }
    }
}

impl fmt::Display for DeploymentStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Sampled phase of instance shutdown.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CloseStage {
    /// The instance is running with no shutdown phase recorded.
    Running,
    /// Diagnostic sampling is disabled.
    #[default]
    Disabled,
    /// Draining selected TCP services before stopping the instance.
    Draining,
    /// Stopping deployments and draining instance tasks and services.
    Deployments,
    /// Waiting for remaining instance-level blocking work.
    Blocking,
    /// Stopping and joining Worker threads.
    WorkerJoin,
    /// Stopping and joining EventLoop threads.
    EventLoopJoin,
    /// Shutdown completed successfully and executor threads were joined.
    Closed,
    /// An error was recorded as the shutdown result.
    Failed,
}

impl CloseStage {
    /// Returns the phase name used in logs.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Disabled => "disabled",
            Self::Draining => "draining",
            Self::Deployments => "deployments",
            Self::Blocking => "blocking",
            Self::WorkerJoin => "worker_join",
            Self::EventLoopJoin => "event_loop_join",
            Self::Closed => "closed",
            Self::Failed => "failed",
        }
    }
}

impl fmt::Display for CloseStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Synchronous operation running on a managed thread when sampled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ThreadOperation {
    /// Polling a managed future.
    FuturePoll,
    /// Destroying a managed future.
    FutureDrop,
    /// Running a blocking job on a Worker thread.
    Blocking,
}

impl ThreadOperation {
    /// Returns the operation name used in logs.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FuturePoll => "future_poll",
            Self::FutureDrop => "future_drop",
            Self::Blocking => "blocking",
        }
    }
}

impl fmt::Display for ThreadOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Current scheduling phase of a managed task or blocking operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskStage {
    /// Submitted or woken and awaiting its next poll.
    Ready,
    /// Returned `Pending` and awaits a wake.
    Waiting,
    /// Executing a synchronous future poll.
    Polling,
    /// Awaiting the source Context's FIFO blocking admission.
    BlockingOrderedWait,
    /// Submitted to the shared Worker pool.
    BlockingQueued,
    /// Executing on a Worker thread.
    BlockingRunning,
}

#[derive(Default)]
struct State {
    active_consumers: usize,
    tasks: BTreeMap<TaskId, task::Detail>,
    queues: HashMap<u64, Weak<QueueStats>>,
    deployments: HashMap<DeploymentId, DeploymentRecord>,
    close_stage: CloseStage,
}

struct DeploymentRecord {
    name: Arc<DeploymentName>,
    parent_id: Option<DeploymentId>,
    stage: DeploymentStage,
}

pub(crate) struct Diagnostics {
    pub instance: u64,
    pub options: DiagnosticsOptions,
    state: Mutex<State>,
    task_counts: [task::Counts; task::SHARDS],
    threads: std::sync::OnceLock<thread::Threads>,
    in_flight: AtomicUsize,
    waiting_replies: AtomicUsize,
    full_events: AtomicU64,
    rejected: AtomicU64,
    late_replies: AtomicU64,
    request_timeouts: AtomicU64,
    dropped_broadcast_messages: AtomicU64,
}

impl Diagnostics {
    // Only advisory counters and ID-indexed metadata live here. Cleanup
    // must still remove stale entries when a previous update panicked.
    fn registry(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn new(instance: u64, options: DiagnosticsOptions) -> Arc<Self> {
        Arc::new(Self {
            instance,
            options,
            in_flight: AtomicUsize::new(0),
            waiting_replies: AtomicUsize::new(0),
            full_events: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            late_replies: AtomicU64::new(0),
            request_timeouts: AtomicU64::new(0),
            dropped_broadcast_messages: AtomicU64::new(0),
            task_counts: Default::default(),
            threads: Default::default(),
            state: Mutex::new(State {
                close_stage: CloseStage::Running,
                ..State::default()
            }),
        })
    }

    pub fn deployment(&self, scope: &DeploymentScope, stage: DeploymentStage) {
        self.record_deployment(scope, stage);
        self.trace_deployment(scope, stage);
    }

    pub fn record_deployment(&self, scope: &DeploymentScope, stage: DeploymentStage) {
        if !self.options.enabled() {
            return;
        }
        let mut state = self.registry();
        if stage == DeploymentStage::Stopped {
            state.deployments.remove(&scope.id);
        } else {
            state.deployments.insert(
                scope.id,
                DeploymentRecord {
                    name: scope.name.clone(),
                    parent_id: scope.parent_id(),
                    stage,
                },
            );
        }
    }

    pub fn trace_deployment(&self, scope: &DeploymentScope, stage: DeploymentStage) {
        if self.options.enabled() {
            lifecycle_log(|| {
                tracing::debug!(
                    instance_id = self.instance,
                    deployment_id = %scope.id,
                    deployment_name = scope.name.get(),
                    parent_id = scope.parent_id().as_ref().map(tracing::field::display),
                    stage = stage.as_str(),
                    "deployment stage"
                );
            });
        }
    }

    pub fn close_stage(&self, stage: CloseStage) {
        if !self.options.enabled() {
            return;
        }
        self.registry().close_stage = stage;
        lifecycle_log(|| {
            tracing::debug!(
                instance_id = self.instance,
                stage = stage.as_str(),
                "close stage"
            );
        });
    }

    pub fn consumer(&self, delta: isize) {
        if self.options.enabled() {
            let mut s = self.registry();
            s.active_consumers = s.active_consumers.saturating_add_signed(delta);
        }
    }

    #[inline]
    pub fn handler_activity(&self, delta: isize) {
        if self.options.enabled() {
            self.in_flight.fetch_add(delta as usize, Ordering::Relaxed);
        }
    }

    pub fn wait_for_reply(&self) -> Option<impl Drop + use<'_>> {
        self.options.enabled().then(|| {
            self.waiting_replies.fetch_add(1, Ordering::Relaxed);
            std::mem::DropGuard::new(&self.waiting_replies, |count| {
                count.fetch_sub(1, Ordering::Relaxed);
            })
        })
    }

    pub fn late_reply(&self) {
        if self.options.enabled() {
            self.late_replies.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn rejected_send(&self) {
        if self.options.enabled() {
            self.rejected.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn timeout(&self) {
        if self.options.enabled() {
            self.request_timeouts.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn dropped(&self, n: usize) {
        if self.options.enabled() {
            self.dropped_broadcast_messages
                .fetch_add(n as u64, Ordering::Relaxed);
        }
    }
}
