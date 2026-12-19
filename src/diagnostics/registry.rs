use super::{CloseStage, DeploymentStage, DiagnosticsOptions, QueueStats, task, thread};
use crate::deployment::{DeploymentName, DeploymentScope};
use crate::{DeploymentId, TaskId};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

#[derive(Default)]
pub(super) struct State {
    pub(super) active_consumers: usize,
    pub(super) tasks: BTreeMap<TaskId, task::Detail>,
    pub(super) queues: HashMap<u64, Weak<QueueStats>>,
    pub(super) deployments: HashMap<DeploymentId, DeploymentRecord>,
    pub(super) close_stage: CloseStage,
}

pub(super) struct DeploymentRecord {
    pub(super) name: Arc<DeploymentName>,
    pub(super) parent_id: Option<DeploymentId>,
    pub(super) stage: DeploymentStage,
}

pub(crate) struct Diagnostics {
    pub instance: u64,
    pub options: DiagnosticsOptions,
    pub(super) state: Mutex<State>,
    pub(super) task_counts: [task::Counts; task::SHARDS],
    pub(super) threads: std::sync::OnceLock<thread::Threads>,
    pub(super) in_flight: AtomicUsize,
    pub(super) waiting_replies: AtomicUsize,
    pub(super) full_events: AtomicU64,
    pub(super) rejected: AtomicU64,
    pub(super) late_replies: AtomicU64,
    pub(super) request_timeouts: AtomicU64,
    pub(super) dropped_broadcast_messages: AtomicU64,
}

impl Diagnostics {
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

    // Contention still waits. Poison disables ordinary reads and writes.
    pub(super) fn try_registry(&self) -> Option<MutexGuard<'_, State>> {
        self.state.lock().ok()
    }

    // Only remove entries whose owner is known. Never clear the poison flag.
    pub(super) fn cleanup_registry(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn deployment(&self, scope: &DeploymentScope, stage: DeploymentStage) {
        self.record_deployment(scope, stage);
        self.trace_deployment(scope, stage);
    }

    pub fn record_deployment(&self, scope: &DeploymentScope, stage: DeploymentStage) {
        if !self.options.enabled() {
            return;
        }
        if stage == DeploymentStage::Stopped {
            self.cleanup_registry().deployments.remove(&scope.id);
        } else if let Some(mut state) = self.try_registry() {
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

    pub fn close_stage(&self, stage: CloseStage) {
        if !self.options.enabled() {
            return;
        }
        if let Some(mut state) = self.try_registry() {
            state.close_stage = stage;
        }
        self.trace_close_stage(stage);
    }

    pub fn consumer(&self, delta: isize) {
        if self.options.enabled()
            && let Some(mut state) = self.try_registry()
        {
            state.active_consumers = state.active_consumers.saturating_add_signed(delta);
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

#[cfg(test)]
mod tests;
