use super::{CloseStage, DeploymentStage, Diagnostics, TaskStage, ThreadOperation};
use crate::{ContextId, DeploymentId, EventLoopId, TaskId};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread::ThreadId;
use std::time::{Duration, Instant};

/// Result of CPU placement at EventLoop startup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AffinityStatus {
    /// The application or platform default left CPU placement to the OS.
    Disabled,
    /// Automatic placement was requested on a platform other than Linux.
    Unsupported,
    /// The OS accepted the single-CPU affinity mask.
    Bound,
    /// CPU discovery or binding failed. The thread retained its inherited mask.
    Fallback,
}

/// Startup placement of one EventLoop, including idle loops. This does not
/// track changes to the thread's affinity after startup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventLoopAffinity {
    /// EventLoop within the instance.
    pub event_loop_id: EventLoopId,
    /// Rust thread identity of the EventLoop.
    pub thread_id: ThreadId,
    /// Logical CPU selected from the allowed set, if any.
    pub requested_cpu: Option<usize>,
    /// Logical CPU successfully bound by the framework, if any.
    pub bound_cpu: Option<usize>,
    /// Outcome of startup CPU placement.
    pub status: AffinityStatus,
}

/// A sampled record for one live managed operation.
#[derive(Debug, Clone)]
pub struct TaskSnapshot {
    /// Identity shared with the task handle when one is available.
    pub task_id: TaskId,
    /// Logical Context that owns the operation.
    pub context_id: ContextId,
    /// Deployment that tracks completion, when the work belongs to one.
    pub deployment_id: Option<DeploymentId>,
    /// Scheduling phase at sampling time.
    pub stage: TaskStage,
    /// Time since submission, including asynchronous waits.
    pub elapsed_since_submission: Duration,
}
/// One OS thread sampled inside a managed synchronous operation.
#[derive(Debug, Clone)]
pub struct ThreadSnapshot {
    /// Physical thread executing the operation.
    pub thread_id: ThreadId,
    /// Assigned EventLoop for local execution, or `None` for Worker execution.
    pub event_loop_id: Option<EventLoopId>,
    /// Logical Context of the operation, including the source of blocking work.
    pub context_id: ContextId,
    /// Managed task associated with the operation.
    pub task_id: TaskId,
    /// Synchronous operation executing when sampled.
    pub operation: ThreadOperation,
    /// Time the current synchronous operation began.
    pub started_at: Instant,
}
/// Lifecycle stage of a deployment present at sampling time.
#[derive(Debug, Clone)]
pub struct DeploymentSnapshot {
    /// Business name, or the default name until the factory and name callback complete.
    pub name: String,
    /// Identity assigned before the factory was dispatched.
    pub deployment_id: DeploymentId,
    /// Deployment that owns this child. Root deployments have no parent.
    pub parent_id: Option<DeploymentId>,
    /// Current stage from queueing through cleanup.
    pub stage: DeploymentStage,
}
/// Counts only registered consumer queues. Capacity is in messages, not bytes.
#[derive(Debug, Clone)]
pub struct QueueSnapshot {
    /// Identity of this registration, distinct from later subscribers at the same address.
    pub consumer_id: u64,
    /// EventBus address of the queue.
    pub address: String,
    /// Context that registered the consumer, when bound.
    pub context_id: Option<ContextId>,
    /// Scope responsible for removing this consumer, when bound.
    pub deployment_id: Option<DeploymentId>,
    /// Maximum number of queued messages plus reserved positions.
    pub capacity: usize,
    /// Messages waiting for the consumer to dequeue them.
    pub queued: usize,
    /// Slots temporarily reserved during delivery before enqueueing.
    pub reserved: usize,
    /// Senders waiting for permission to enqueue.
    pub waiting_senders: usize,
    /// Observed full-queue events since this registration began.
    pub full_events: u64,
}
/// Sampling view. Counters include lifecycle drivers and blocking work as tasks;
/// active_thread_operations lists only in-progress managed poll/drop/blocking operations.
/// Bare Tokio tasks and time spent waiting for the Worker execution gate are
/// not monitored. Successful close leaves all active counts at zero.
#[derive(Debug, Clone, Default)]
pub struct DiagnosticsSnapshot {
    /// Whether the instance collects runtime diagnostics.
    pub enabled: bool,
    /// Process-unique identity of the Vertx instance.
    pub instance_id: u64,
    /// Deployments in startup, running or cleanup.
    pub active_deployments: usize,
    /// Registrations currently present in the address router.
    pub active_consumers: usize,
    /// Messages queued across registered consumers.
    pub queued_messages: usize,
    /// Slots temporarily reserved during delivery across registered consumers.
    pub reserved_slots: usize,
    /// Senders waiting for capacity across registered consumers.
    pub waiting_senders: usize,
    /// Cumulative count of observed full queues, including removed consumers.
    pub queue_full_events: u64,
    /// Sampled queue details when enabled.
    pub queues: Vec<QueueSnapshot>,
    /// Whether some registered queues are omitted from the details.
    pub queue_details_truncated: bool,
    /// Managed operations whose tracked state has yet to be destroyed.
    pub active_tasks: usize,
    /// Tasks ready for their next poll.
    pub ready_tasks: usize,
    /// Blocking operations waiting for ordering or a Worker thread.
    pub waiting_blocking_tasks: usize,
    /// Blocking operations running on Worker threads.
    pub running_blocking_tasks: usize,
    /// Cumulative count of managed operations completed successfully.
    pub completed_tasks: u64,
    /// Cumulative count of failed managed operations.
    pub failed_tasks: u64,
    /// Cumulative count of cancelled managed operations.
    pub cancelled_tasks: u64,
    /// Cumulative count of EventBus requests whose budget expired.
    pub request_timeouts: u64,
    /// Cumulative count of individual broadcast deliveries dropped.
    pub dropped_broadcast_messages: u64,
    /// Active managed message handlers, including those draining after unregister.
    pub active_message_handlers: usize,
    /// Requesters waiting for a reply after successful enqueue, excluding admission waits.
    pub waiting_replies: usize,
    /// Individual message observations lost to contention, overflow or reader closure.
    pub dropped_message_observations: u64,
    /// Replies whose requester had already left, including automatic responses.
    pub late_replies: u64,
    /// Automatic replies that could not be delivered to the requester.
    pub automatic_reply_failures: u64,
    /// Rejected immediate sends including full, closed and mismatched routes.
    pub rejected_try_sends: u64,
    /// Instance lifecycle stage, including [`CloseStage::Closed`] after the executor joins.
    pub close_stage: CloseStage,
    /// Stage of each deployment still present at the time of sampling.
    pub deployments: Vec<DeploymentSnapshot>,
    /// Bounded set of live operation details when collection is enabled.
    pub tasks: Vec<TaskSnapshot>,
    /// Whether some live tasks are omitted from the details.
    pub task_details_truncated: bool,
    /// Synchronous operations currently executing on managed threads.
    pub active_thread_operations: Vec<ThreadSnapshot>,
    /// Immutable startup records in EventLoop order. Empty when diagnostics are disabled.
    pub event_loop_affinities: Arc<[EventLoopAffinity]>,
}
impl Diagnostics {
    pub fn snapshot(&self) -> DiagnosticsSnapshot {
        if !self.options.enabled() {
            return DiagnosticsSnapshot {
                instance_id: self.instance,
                ..DiagnosticsSnapshot::default()
            };
        }
        let (mut out, queues) = {
            let state = self.registry();
            let mut out = state.summary.clone();
            out.enabled = true;
            out.waiting_replies = self.waiting_replies.load(Ordering::Relaxed);
            out.active_message_handlers = self.in_flight.load(Ordering::Relaxed);
            out.dropped_message_observations =
                self.dropped_message_observations.load(Ordering::Relaxed);
            out.queue_full_events = self.full_events.load(Ordering::Relaxed);
            out.rejected_try_sends = self.rejected.load(Ordering::Relaxed);
            out.instance_id = self.instance;
            out.close_stage = state.close_stage;
            out.active_deployments = state.deployments.len();
            out.deployments = state
                .deployments
                .iter()
                .map(|(&deployment_id, record)| DeploymentSnapshot {
                    deployment_id,
                    name: record.name.get().to_owned(),
                    parent_id: record.parent_id,
                    stage: record.stage,
                })
                .collect();
            if !self.state.is_poisoned() && !state.tasks.is_empty() {
                // Sampling takes the registry lock before the individual stage.
                // Finish releases the stage before removing the registry entry.
                let now = Instant::now();
                out.tasks.reserve(state.tasks.len());
                out.tasks.extend(
                    state
                        .tasks
                        .iter()
                        .filter_map(|(&id, detail)| detail.sample(id, now)),
                );
            }
            let queues = state.sample_queues(&mut out, &self.options);
            (out, queues)
        };
        for counts in &self.task_counts {
            counts.sample(&mut out);
        }
        for shard in &self.threads {
            let Ok(active) = shard.0.lock() else { continue };
            out.active_thread_operations
                .extend(active.values().map(|thread| thread.snapshot.clone()));
        }
        out.task_details_truncated =
            self.options.task_details() && out.active_tasks > out.tasks.len();
        out.queues = queues
            .into_iter()
            .map(super::queue::QueueSample::snapshot)
            .collect();
        out.queues.sort_by_key(|queue| queue.consumer_id);
        out
    }
}
