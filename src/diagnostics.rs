//! Read-only sampling diagnostics. No executor locks, user futures or Contexts
//! are retained here; snapshots are not globally transactional.

pub use crate::{
    context::ContextId,
    eventloop::EventLoopId,
    execution_info::{ExecutionInfo, ExecutorThread},
    threading_model::ThreadingModel,
};
mod blocked_thread_checker;
mod queue;
mod snapshot;
mod task;

pub(crate) use blocked_thread_checker::BlockedThreadChecker;
pub(crate) use queue::QueueStats;
pub use snapshot::{
    AffinityStatus, DeploymentSnapshot, DiagnosticsSnapshot, EventLoopAffinity, QueueSnapshot,
    TaskSnapshot, ThreadSnapshot,
};
pub(crate) use task::{OperationGuard, TaskRecord};

use crate::{DeploymentId, TaskId};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

// Lifecycle events must never prevent stop, error delivery or thread joins.
// Run only the log emission here, after updating state and releasing locks.
pub(crate) fn lifecycle_log(emit: impl FnOnce()) {
    let _ = catch_unwind(AssertUnwindSafe(emit));
}

/// Lifecycle phase of a deployment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeploymentStage {
    /// Registered for startup and awaiting executor dispatch.
    Queued,
    /// Constructing the verticle or running its start callback.
    Starting,
    /// Startup completed and the deployment is ready.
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

/// Lightweight counters and current synchronous operations are enabled by default.
/// Task and queue details are opt-in with bounded snapshot output; no history
/// is retained. Queue summary metadata scales with registered consumers.
#[derive(Debug, Clone)]
pub struct DiagnosticsOptions {
    /// Enables runtime counters, current operations and optional detail collection.
    pub enabled: bool,
    /// Includes individual live task records in a snapshot.
    pub task_details: bool,
    /// Includes individual registered queue records in a snapshot.
    pub queue_details: bool,
    /// Caps the number of queue details returned per snapshot.
    pub max_queue_details: usize,
    /// Caps the number of task details tracked concurrently.
    pub max_task_details: usize,
    /// Logs a slow synchronous poll or drop on an EventLoop after it returns.
    pub event_loop_poll_threshold: Duration,
    /// Logs a slow synchronous poll or drop on a Worker after it returns.
    pub worker_poll_threshold: Duration,
    /// Logs a long blocking closure after it returns.
    pub blocking_threshold: Duration,
    /// Spawns a separate thread to warn about operations still running above
    /// their threshold. `None` disables it and a zero interval is invalid.
    /// Requires diagnostics to be enabled.
    pub blocked_thread_check_interval: Option<Duration>,
}
impl Default for DiagnosticsOptions {
    fn default() -> Self {
        Self {
            enabled: true,
            task_details: false,
            queue_details: false,
            max_queue_details: 1024,
            max_task_details: 1024,
            event_loop_poll_threshold: Duration::from_millis(100),
            worker_poll_threshold: Duration::from_secs(1),
            blocking_threshold: Duration::from_secs(1),
            blocked_thread_check_interval: None,
        }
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
    summary: DiagnosticsSnapshot,
    tasks: BTreeMap<TaskId, task::Detail>,
    queues: HashMap<u64, Weak<QueueStats>>,
    deployments: HashMap<DeploymentId, DeploymentRecord>,
    close_stage: CloseStage,
}

struct ActiveOperation {
    snapshot: ThreadSnapshot,
    threshold: Duration,
    warned: bool,
}

struct DeploymentRecord {
    parent_id: Option<DeploymentId>,
    stage: DeploymentStage,
}
pub(crate) struct Diagnostics {
    pub instance: u64,
    pub options: DiagnosticsOptions,
    state: Mutex<State>,
    task_counts: [Arc<task::Counts>; task::SHARDS],
    threads: [task::ThreadShard; task::SHARDS],
    pub dropped_message_observations: AtomicU64,
    in_flight: AtomicUsize,
    full_events: AtomicU64,
    rejected: AtomicU64,
}
impl Diagnostics {
    pub fn new(instance: u64, options: DiagnosticsOptions) -> Arc<Self> {
        Arc::new(Self {
            instance,
            options,
            dropped_message_observations: AtomicU64::new(0),
            in_flight: AtomicUsize::new(0),
            full_events: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            task_counts: Default::default(),
            threads: Default::default(),
            state: Mutex::new(State {
                close_stage: CloseStage::Running,
                ..State::default()
            }),
        })
    }
    pub fn deployment(
        &self,
        id: DeploymentId,
        parent_id: Option<DeploymentId>,
        stage: DeploymentStage,
    ) {
        self.record_deployment(id, parent_id, stage);
        self.trace_deployment(id, parent_id, stage);
    }

    pub fn record_deployment(
        &self,
        id: DeploymentId,
        parent_id: Option<DeploymentId>,
        stage: DeploymentStage,
    ) {
        if !self.options.enabled {
            return;
        }
        let mut state = self.state.lock().unwrap();
        if stage == DeploymentStage::Stopped {
            state.deployments.remove(&id);
        } else {
            state
                .deployments
                .insert(id, DeploymentRecord { parent_id, stage });
        }
    }

    pub fn trace_deployment(
        &self,
        id: DeploymentId,
        parent_id: Option<DeploymentId>,
        stage: DeploymentStage,
    ) {
        if self.options.enabled {
            lifecycle_log(
                || tracing::debug!(instance_id = self.instance, deployment_id = %id, parent_id = parent_id.as_ref().map(tracing::field::display), stage = stage.as_str(), "deployment stage"),
            );
        }
    }
    pub fn close_stage(&self, stage: CloseStage) {
        if !self.options.enabled {
            return;
        }
        self.state.lock().unwrap().close_stage = stage;
        lifecycle_log(|| {
            tracing::debug!(
                instance_id = self.instance,
                stage = stage.as_str(),
                "close stage"
            );
        });
    }
    pub fn consumer(&self, delta: isize) {
        if self.options.enabled {
            let mut s = self.state.lock().unwrap();
            s.summary.active_consumers = s.summary.active_consumers.saturating_add_signed(delta);
        }
    }
    #[inline]
    pub fn handler_activity(&self, delta: isize) {
        if self.options.enabled {
            self.in_flight.fetch_add(delta as usize, Ordering::Relaxed);
        }
    }

    pub fn late_reply(&self, automatic: bool) {
        if self.options.enabled {
            let mut state = self.state.lock().unwrap();
            state.summary.late_replies += 1;
            state.summary.automatic_reply_failures += u64::from(automatic);
        }
    }

    pub fn rejected_send(&self) {
        if self.options.enabled {
            self.rejected.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn timeout(&self) {
        if self.options.enabled {
            self.state.lock().unwrap().summary.request_timeouts += 1;
        }
    }
    pub fn dropped(&self, n: usize) {
        if self.options.enabled {
            self.state
                .lock()
                .unwrap()
                .summary
                .dropped_broadcast_messages += n as u64;
        }
    }
}
