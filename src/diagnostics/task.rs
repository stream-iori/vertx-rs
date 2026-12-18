use super::{
    ActiveOperation, Diagnostics, DiagnosticsSnapshot, TaskSnapshot, TaskStage, ThreadOperation,
    ThreadSnapshot,
};
use crate::{ContextId, DeploymentId, EventLoopId, TaskId, VertxError};
use futures::task::{ArcWake, waker};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, Weak};
use std::task::Waker;
use std::thread::ThreadId;
use std::time::{Duration, Instant};

pub(super) const SHARDS: usize = 8;

// A task keeps its shard when woken on another thread. Only its own stage
// lock serializes wake, poll and finish. No instance lock on these paths.
#[derive(Default)]
#[repr(align(128))]
pub(super) struct Counts {
    active: AtomicUsize,
    ready: AtomicUsize,
    waiting_blocking_tasks: AtomicUsize,
    running_blocking_tasks: AtomicUsize,
    completed: AtomicU64,
    failed: AtomicU64,
    cancelled: AtomicU64,
}

impl Counts {
    fn adjust(&self, stage: TaskStage, delta: isize) {
        let counter = match stage {
            TaskStage::Ready => &self.ready,
            TaskStage::BlockingOrderedWait | TaskStage::BlockingQueued => {
                &self.waiting_blocking_tasks
            }
            TaskStage::BlockingRunning => &self.running_blocking_tasks,
            _ => return,
        };
        counter.fetch_add(delta as usize, Relaxed);
    }

    pub(super) fn sample(&self, out: &mut DiagnosticsSnapshot) {
        out.active_tasks += self.active.load(Relaxed);
        out.ready_tasks += self.ready.load(Relaxed);
        out.waiting_blocking_tasks += self.waiting_blocking_tasks.load(Relaxed);
        out.running_blocking_tasks += self.running_blocking_tasks.load(Relaxed);
        out.completed_tasks += self.completed.load(Relaxed);
        out.failed_tasks += self.failed.load(Relaxed);
        out.cancelled_tasks += self.cancelled.load(Relaxed);
    }
}

#[derive(Default)]
#[repr(align(128))]
pub(super) struct ThreadShard(pub(super) Mutex<HashMap<ThreadId, ActiveOperation>>);

thread_local! {
    static SLOT: usize = {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        NEXT.fetch_add(1, Relaxed) % SHARDS
    };
}

pub(super) struct Detail {
    context_id: ContextId,
    deployment_id: Option<DeploymentId>,
    state: Arc<Mutex<StageState>>,
}

impl Detail {
    pub(super) fn sample(&self, task_id: TaskId, now: Instant) -> Option<TaskSnapshot> {
        let state = self.state.lock().ok()?;
        Some(TaskSnapshot {
            task_id,
            context_id: self.context_id,
            deployment_id: self.deployment_id,
            stage: state.phase?,
            elapsed_since_submission: now.duration_since(state.started),
        })
    }
}

struct StageState {
    started: Instant,
    phase: Option<TaskStage>,
    ready_since: Option<Instant>,
    counts: Arc<Counts>,
}
impl StageState {
    fn set(&mut self, stage: TaskStage) {
        if let Some(previous) = self.phase.replace(stage) {
            self.counts.adjust(previous, -1);
        }
        self.counts.adjust(stage, 1);
    }
}

impl Diagnostics {
    pub fn task(
        self: &Arc<Self>,
        id: TaskId,
        context_id: ContextId,
        deployment_id: Option<DeploymentId>,
        stage: TaskStage,
    ) -> TaskRecord {
        let mut record = TaskRecord {
            diagnostics: self.clone(),
            id,
            context_id,
            deployment_id,
            stage: None,
            cached: None,
            tracked: false,
            outcome: None,
            error_kind: None,
        };
        if !self.options.enabled() {
            return record;
        }
        let started = Instant::now();
        let counts = self.task_counts[id.0 as usize % SHARDS].clone();
        counts.active.fetch_add(1, Relaxed);
        counts.adjust(stage, 1);
        let state = Arc::new(Mutex::new(StageState {
            started,
            phase: Some(stage),
            ready_since: (stage == TaskStage::Ready).then_some(started),
            counts,
        }));
        if self.options.task_details()
            && let Ok(mut registry) = self.state.lock()
            && registry.tasks.len() < self.options.max_task_details()
        {
            registry.tasks.insert(
                id,
                Detail {
                    context_id,
                    deployment_id,
                    state: state.clone(),
                },
            );
            record.tracked = true;
        }
        record.stage = Some(state);
        record
    }

    pub fn operation(
        &self,
        task: &TaskRecord,
        event_loop_id: Option<EventLoopId>,
        operation: ThreadOperation,
        threshold: Duration,
    ) -> Option<OperationGuard<'_>> {
        if !self.options.enabled() {
            return None;
        }
        let current = ThreadSnapshot {
            thread_id: std::thread::current().id(),
            event_loop_id,
            context_id: task.context_id,
            task_id: task.id,
            operation,
            started_at: Instant::now(),
        };
        let shard = &self.threads[SLOT.with(|index| *index)];
        let prev = shard.0.lock().ok()?.insert(
            current.thread_id,
            ActiveOperation {
                snapshot: current.clone(),
                threshold,
                warned: false,
            },
        );
        Some(OperationGuard {
            instance: self.instance,
            shard,
            current,
            prev,
            threshold,
        })
    }
}

#[derive(Clone, Copy)]
enum TaskOutcome {
    Completed,
    Failed,
    Cancelled,
}

impl TaskOutcome {
    fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

pub(crate) struct TaskRecord {
    diagnostics: Arc<Diagnostics>,
    pub id: TaskId,
    context_id: ContextId,
    deployment_id: Option<DeploymentId>,
    stage: Option<Arc<Mutex<StageState>>>,
    cached: Option<Arc<ReadyWake>>,
    tracked: bool,
    outcome: Option<TaskOutcome>,
    error_kind: Option<&'static str>,
}
impl TaskRecord {
    pub fn pending(&mut self) {
        let Some(state) = &self.stage else { return };
        let Ok(mut current) = state.lock() else {
            return;
        };
        // A wake during poll has already changed the phase to Ready.
        if current.phase == Some(TaskStage::Polling) {
            current.set(TaskStage::Waiting);
        }
    }
    pub fn stage(&mut self, stage: TaskStage) {
        let Some(state) = &self.stage else { return };
        let Ok(mut current) = state.lock() else {
            return;
        };
        let since = current.ready_since.take();
        current.set(stage);
        drop(current);
        if let Some(since) = since
            && stage == TaskStage::Polling
        {
            crate::diagnostics::lifecycle_log(
                || tracing::trace!(task_id = %self.id, ready_queue_wait = ?since.elapsed(), "task dequeued for poll"),
            );
        }
    }
    pub fn result<T>(&mut self, result: &crate::Result<T>, cancelled: bool) {
        self.error_kind = result.as_ref().err().map(VertxError::kind);
        self.outcome = Some(match result {
            Ok(_) => TaskOutcome::Completed,
            Err(_) if cancelled => TaskOutcome::Cancelled,
            Err(_) => TaskOutcome::Failed,
        });
    }
    pub fn failed(&mut self) {
        self.outcome = Some(TaskOutcome::Failed);
        self.error_kind = Some("panic");
    }
    pub fn waker(&mut self, original: &Waker) -> Waker {
        let Some(state) = &self.stage else {
            return original.clone();
        };
        if let Some(cached) = &self.cached
            && cached.original.will_wake(original)
        {
            return waker(cached.clone());
        }
        let ready = Arc::new(ReadyWake {
            original: original.clone(),
            stage: Arc::downgrade(state),
        });
        self.cached = Some(ready.clone());
        waker(ready)
    }
    pub fn finish(&mut self) {
        let Some(state) = self.stage.take() else {
            return;
        };
        // Even if stage sampling failed, this record still owns one active count.
        let mut current = state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let started = current.started;
        if let Some(stage) = current.phase.take() {
            current.counts.adjust(stage, -1);
        }
        let counts = &current.counts;
        counts.active.fetch_sub(1, Relaxed);
        let outcome = self.outcome.unwrap_or_else(|| {
            if std::thread::panicking() {
                TaskOutcome::Failed
            } else {
                TaskOutcome::Cancelled
            }
        });
        match outcome {
            TaskOutcome::Completed => &counts.completed,
            TaskOutcome::Failed => &counts.failed,
            TaskOutcome::Cancelled => &counts.cancelled,
        }
        .fetch_add(1, Relaxed);
        drop(current);
        if self.tracked {
            self.diagnostics.registry().tasks.remove(&self.id);
        }
        // Break the task's link back to its executor waker on every exit.
        // Externally held wrappers only have a weak link to the stage.
        self.cached = None;
        crate::diagnostics::lifecycle_log(|| {
            tracing::debug!(
                instance_id = self.diagnostics.instance, deployment_id = self.deployment_id.as_ref().map(tracing::field::display),
                context_id = %self.context_id, task_id = %self.id, outcome = outcome.as_str(),
                error_kind = self.error_kind, total_elapsed = ?started.elapsed(),
                "task finished after user drop"
            )
        });
    }
}
impl Drop for TaskRecord {
    fn drop(&mut self) {
        self.finish();
    }
}
struct ReadyWake {
    original: Waker,
    stage: Weak<Mutex<StageState>>,
}
impl ArcWake for ReadyWake {
    fn wake_by_ref(this: &Arc<Self>) {
        this.mark_ready();
        this.original.wake_by_ref();
    }
}

impl ReadyWake {
    fn mark_ready(&self) {
        let Some(stage) = self.stage.upgrade() else {
            return;
        };
        let Ok(mut current) = stage.lock() else {
            return;
        };
        if matches!(current.phase, Some(TaskStage::Waiting | TaskStage::Polling)) {
            current.set(TaskStage::Ready);
            current.ready_since = Some(Instant::now());
        }
    }
}

pub(crate) struct OperationGuard<'a> {
    instance: u64,
    shard: &'a ThreadShard,
    current: ThreadSnapshot,
    prev: Option<ActiveOperation>,
    threshold: Duration,
}
impl Drop for OperationGuard<'_> {
    fn drop(&mut self) {
        let mut threads = self
            .shard
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(prev) = self.prev.take() {
            threads.insert(self.current.thread_id, prev);
        } else {
            threads.remove(&self.current.thread_id);
        }
        drop(threads);
        let elapsed = self.current.started_at.elapsed();
        if elapsed >= self.threshold {
            crate::diagnostics::lifecycle_log(|| {
                tracing::warn!(
                    instance_id = self.instance, context_id = %self.current.context_id,
                    task_id = %self.current.task_id, thread_id = ?self.current.thread_id,
                    event_loop_id = ?self.current.event_loop_id, operation = self.current.operation.as_str(),
                    synchronous_elapsed = ?elapsed, "slow synchronous operation returned"
                )
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DiagnosticsOptions;

    #[derive(Default)]
    struct Probe(AtomicUsize);
    impl ArcWake for Probe {
        fn wake_by_ref(this: &Arc<Self>) {
            this.0.fetch_add(1, Relaxed);
        }
    }

    #[test]
    fn reuses_equivalent_wakers_and_forwards_old_wakes_without_reviving_a_task() {
        let diag = Diagnostics::new(1, DiagnosticsOptions::default().with_task_details(true));
        let mut record = diag.task(TaskId::next(), ContextId(1), None, TaskStage::Ready);
        let first = Arc::new(Probe::default());
        let second = Arc::new(Probe::default());
        let original = waker(first.clone());
        record.stage(TaskStage::Polling);
        let old = record.waker(&original);
        assert!(old.will_wake(&record.waker(&original)));
        let new = record.waker(&waker(second.clone()));
        assert!(!old.will_wake(&new));
        let cross = old.clone();
        std::thread::spawn(move || cross.wake()).join().unwrap();
        record.pending();
        new.wake_by_ref();
        let snapshot = diag.snapshot();
        assert_eq!(snapshot.ready_tasks, 1);
        assert_eq!(snapshot.tasks[0].stage, TaskStage::Ready);
        assert_eq!(first.0.load(Relaxed), 1);
        assert_eq!(second.0.load(Relaxed), 1);
        drop(new);
        record.finish();
        assert_eq!(Arc::strong_count(&second), 1);
        old.wake();
        assert_eq!(first.0.load(Relaxed), 2);
        let snapshot = diag.snapshot();
        assert_eq!(snapshot.ready_tasks, 0);
        assert_eq!(snapshot.active_tasks, 0);
        assert!(snapshot.tasks.is_empty());
    }

    #[tokio::test]
    async fn poisoned_diagnostics_do_not_block_requests_or_runtime_close() {
        use crate::eventbus::RequestAddress;
        const PING: RequestAddress<(), i32> = RequestAddress::new("ping");
        let vertx = crate::Vertx::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .build()
            .unwrap();
        crate::error::poison(&vertx.inner.services.diagnostics.state);
        struct Ping;
        impl crate::Verticle for Ping {
            async fn start(&mut self, ctx: &crate::EventLoopContext) -> crate::Result<()> {
                ctx.vertx()
                    .event_bus()
                    .consumer(&PING)?
                    .register(|request| request.reply(42))?;
                Ok(())
            }
        }
        let deployment = vertx.deploy(Ping).await.unwrap();
        assert_eq!(vertx.event_bus().request(&PING, ()).await.unwrap(), 42);
        deployment.stop().await.unwrap();
        vertx.close().await.unwrap();
        assert_eq!(vertx.diagnostics_snapshot().active_tasks, 0);
    }

    #[test]
    fn poisoned_diagnostics_skip_details_but_finish_and_forward_wakes() {
        let diag = Diagnostics::new(1, DiagnosticsOptions::default().with_task_details(true));
        let mut record = diag.task(TaskId::next(), ContextId(1), None, TaskStage::Ready);
        let probe = Arc::new(Probe::default());
        let wake = record.waker(&waker(probe.clone()));
        crate::error::poison(record.stage.as_ref().unwrap());
        assert!(diag.snapshot().tasks.is_empty());
        crate::error::poison(&diag.state);
        record.stage(TaskStage::Polling);
        record.pending();
        wake.wake();
        assert_eq!(probe.0.load(Relaxed), 1);
        record.finish();
        assert_eq!(diag.snapshot().active_tasks, 0);
        assert!(diag.registry().tasks.is_empty());
    }

    #[test]
    fn disabled_records_use_the_executor_waker_and_no_stage() {
        let diag = Diagnostics::new(1, DiagnosticsOptions::default().with_enabled(false));
        let mut record = diag.task(TaskId::next(), ContextId(1), None, TaskStage::Ready);
        let original = waker(Arc::new(Probe::default()));
        assert!(record.waker(&original).will_wake(&original));
        assert!(record.stage.is_none() && record.cached.is_none());
        assert!(
            diag.operation(&record, None, ThreadOperation::FuturePoll, Duration::ZERO)
                .is_none()
        );
    }

    #[test]
    fn nested_operations_restore_the_outer_thread_record() {
        let diag = Diagnostics::new(1, Default::default());
        let outer = diag.task(TaskId::next(), ContextId(1), None, TaskStage::Ready);
        let inner = diag.task(TaskId::next(), ContextId(2), None, TaskStage::Ready);
        let guard = diag.operation(&outer, None, ThreadOperation::FuturePoll, Duration::MAX);
        {
            let _nested = diag.operation(&inner, None, ThreadOperation::FutureDrop, Duration::MAX);
            let threads = diag.snapshot().active_thread_operations;
            assert_eq!(threads.len(), 1);
            assert_eq!(threads[0].task_id, inner.id);
        }
        assert_eq!(
            diag.snapshot().active_thread_operations[0].task_id,
            outer.id
        );
        drop(guard);
        assert!(diag.snapshot().active_thread_operations.is_empty());
    }
}
