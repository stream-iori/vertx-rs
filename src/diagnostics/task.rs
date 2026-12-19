use super::{Diagnostics, DiagnosticsSnapshot, TaskSnapshot, TaskStage};
use crate::{ContextId, DeploymentId, TaskId};
use futures::task::{ArcWake, waker};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicU64, AtomicUsize};
use std::sync::{Arc, Mutex, Weak};
use std::task::Waker;
use std::time::Instant;

pub(super) const SHARDS: usize = 8;

// Each task keeps the same shard even when a different Worker resumes it.
#[derive(Default)]
#[repr(align(128))]
pub(super) struct Counts {
    active: AtomicUsize,
    waiting_blocking: AtomicUsize,
    running_blocking: AtomicUsize,
    completed: AtomicU64,
    failed: AtomicU64,
    cancelled: AtomicU64,
}

impl Counts {
    pub(super) fn sample(&self, out: &mut DiagnosticsSnapshot) {
        out.active_tasks += self.active.load(Relaxed);
        out.waiting_blocking_tasks += self.waiting_blocking.load(Relaxed);
        out.running_blocking_tasks += self.running_blocking.load(Relaxed);
        out.completed_tasks += self.completed.load(Relaxed);
        out.failed_tasks += self.failed.load(Relaxed);
        out.cancelled_tasks += self.cancelled.load(Relaxed);
    }
}

pub(super) struct Detail {
    context_id: ContextId,
    deployment_id: Option<DeploymentId>,
    started: Instant,
    stage: Arc<Mutex<Option<TaskStage>>>,
}

impl Detail {
    pub(super) fn sample(&self, task_id: TaskId, now: Instant) -> Option<TaskSnapshot> {
        Some(TaskSnapshot {
            task_id,
            context_id: self.context_id,
            deployment_id: self.deployment_id,
            stage: (*self.stage.lock().ok()?)?,
            elapsed_since_submission: now.duration_since(self.started),
        })
    }
}

impl Diagnostics {
    pub fn task(
        self: &Arc<Self>,
        id: TaskId,
        context_id: ContextId,
        deployment_id: Option<DeploymentId>,
        initial: TaskStage,
    ) -> TaskRecord {
        let mut record = TaskRecord {
            diagnostics: self.clone(),
            id,
            context_id,
            activity: None,
            stage: None,
            cached: None,
            outcome: None,
        };
        if !self.options.enabled() {
            return record;
        }

        let counts = self.counts(id);
        counts.active.fetch_add(1, Relaxed);
        record.activity = Some(if initial == TaskStage::BlockingOrderedWait {
            counts.waiting_blocking.fetch_add(1, Relaxed);
            Activity::WaitingBlocking
        } else {
            Activity::Future
        });

        if self.options.task_details()
            && let Some(mut registry) = self.try_registry()
            && registry.tasks.len() < self.options.max_task_details()
        {
            let stage = Arc::new(Mutex::new(Some(initial)));
            registry.tasks.insert(
                id,
                Detail {
                    context_id,
                    deployment_id,
                    started: Instant::now(),
                    stage: stage.clone(),
                },
            );
            record.stage = Some(stage);
        }
        record
    }

    fn counts(&self, id: TaskId) -> &Counts {
        &self.task_counts[id.0 as usize % SHARDS]
    }
}

enum Activity {
    Future,
    WaitingBlocking,
    RunningBlocking,
}

enum TaskOutcome {
    Completed,
    Failed,
    Cancelled,
}

pub(crate) struct TaskRecord {
    diagnostics: Arc<Diagnostics>,
    pub id: TaskId,
    pub(super) context_id: ContextId,
    // Taken after user drop to release the counters exactly once.
    activity: Option<Activity>,
    stage: Option<Arc<Mutex<Option<TaskStage>>>>,
    cached: Option<Arc<ReadyWake>>,
    outcome: Option<TaskOutcome>,
}

impl TaskRecord {
    pub fn start_blocking(&mut self) {
        if let Some(Activity::WaitingBlocking) = self.activity {
            let counts = self.diagnostics.counts(self.id);
            counts.waiting_blocking.fetch_sub(1, Relaxed);
            counts.running_blocking.fetch_add(1, Relaxed);
            self.activity = Some(Activity::RunningBlocking);
        }
        self.stage(TaskStage::BlockingRunning);
    }

    pub fn pending(&mut self) {
        // A wake during poll has already changed the phase to Ready.
        if let Some(stage) = &self.stage
            && let Ok(mut current) = stage.lock()
            && *current == Some(TaskStage::Polling)
        {
            *current = Some(TaskStage::Waiting);
        }
    }

    pub fn stage(&self, phase: TaskStage) {
        if let Some(stage) = &self.stage
            && let Ok(mut current) = stage.lock()
        {
            *current = Some(phase);
        }
    }

    pub fn result<T>(&mut self, result: &crate::Result<T>, cancelled: bool) {
        self.outcome = Some(match result {
            Ok(_) => TaskOutcome::Completed,
            Err(_) if cancelled => TaskOutcome::Cancelled,
            Err(_) => TaskOutcome::Failed,
        });
    }

    pub fn failed(&mut self) {
        self.outcome = Some(TaskOutcome::Failed);
    }

    pub fn waker(&mut self, original: &Waker) -> Option<Waker> {
        let state = self.stage.as_ref()?;
        if let Some(cached) = &self.cached
            && cached.original.will_wake(original)
        {
            return Some(waker(cached.clone()));
        }
        let ready = Arc::new(ReadyWake {
            original: original.clone(),
            stage: Arc::downgrade(state),
        });
        self.cached = Some(ready.clone());
        Some(waker(ready))
    }

    pub fn finish(&mut self) {
        let Some(activity) = self.activity.take() else {
            return;
        };
        if let Some(stage) = self.stage.take() {
            // Mark the entry finished before removal, releasing the stage lock first.
            stage
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            self.diagnostics.cleanup_registry().tasks.remove(&self.id);
        }
        let counts = self.diagnostics.counts(self.id);
        match activity {
            Activity::Future => {}
            Activity::WaitingBlocking => {
                counts.waiting_blocking.fetch_sub(1, Relaxed);
            }
            Activity::RunningBlocking => {
                counts.running_blocking.fetch_sub(1, Relaxed);
            }
        }
        counts.active.fetch_sub(1, Relaxed);
        let outcome = self.outcome.take().unwrap_or_else(|| {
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
        self.cached = None;
    }
}

impl Drop for TaskRecord {
    fn drop(&mut self) {
        self.finish();
    }
}

struct ReadyWake {
    original: Waker,
    stage: Weak<Mutex<Option<TaskStage>>>,
}

impl ArcWake for ReadyWake {
    fn wake_by_ref(this: &Arc<Self>) {
        if let Some(stage) = this.stage.upgrade()
            && let Ok(mut current) = stage.lock()
            && matches!(*current, Some(TaskStage::Waiting | TaskStage::Polling))
        {
            *current = Some(TaskStage::Ready);
        }
        this.original.wake_by_ref();
    }
}

#[cfg(test)]
mod tests;
