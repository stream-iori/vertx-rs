//! A scope serializes admission and stop under the same lock. Release the
//! lock before unregistering resources, aborting tasks or signalling stop.
mod admission;
mod resources;

pub(crate) use admission::InstanceAdmission;
use resources::ScopeAdmission;
pub(crate) use resources::{ResourceId, ResourceOwner, ResourceRegistration};

use crate::deployment::{
    DeploymentScope,
    service::{CriticalTaskRegistration, ServiceSlot, Supervisor},
};
use crate::task::{AbortHandle, ActiveTasks};
use crate::{DeploymentId, Result, TaskId, VertxError};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tokio_util::task::task_tracker::TaskTrackerToken;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum ScopeOwner {
    Instance,
    Deployment(DeploymentId),
}

impl ScopeOwner {
    pub fn terminated(self) -> VertxError {
        match self {
            Self::Instance => VertxError::VertxClosed,
            Self::Deployment(id) => VertxError::DeploymentUnavailable(id),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Starting,
    Running,
    Stopping,
}

struct ScopeState {
    phase: Phase,
    tasks: ActiveTasks,
    resources: HashMap<ResourceId, ResourceRegistration>,
    children: HashMap<DeploymentId, Arc<DeploymentScope>>,
}

pub(crate) struct WorkScope {
    pub service: ServiceSlot,
    pub owner: ScopeOwner,
    pub cancel: CancellationToken,
    pub stopping: Arc<AtomicBool>,
    instance_admission: InstanceAdmission,
    state: Mutex<ScopeState>,
    pub(crate) blocking_poisoned: AtomicBool,
    tracker: TaskTracker,
    blocking: TaskTracker,
}

impl WorkScope {
    pub fn instance() -> Self {
        Self::new(
            ScopeOwner::Instance,
            CancellationToken::new(),
            InstanceAdmission::default(),
        )
    }

    pub fn deployment(&self, id: DeploymentId) -> Self {
        Self::new(
            ScopeOwner::Deployment(id),
            self.cancel.child_token(),
            self.instance_admission.clone(),
        )
    }

    fn new(
        owner: ScopeOwner,
        cancel: CancellationToken,
        instance_admission: InstanceAdmission,
    ) -> Self {
        let phase = match owner {
            ScopeOwner::Instance => Phase::Running,
            ScopeOwner::Deployment(_) => Phase::Starting,
        };
        Self {
            owner,
            service: Default::default(),
            cancel,
            stopping: Arc::new(AtomicBool::new(false)),
            instance_admission,
            blocking_poisoned: AtomicBool::new(false),
            state: Mutex::new(ScopeState {
                phase,
                tasks: ActiveTasks::default(),
                resources: HashMap::new(),
                children: HashMap::new(),
            }),
            tracker: TaskTracker::new(),
            blocking: TaskTracker::new(),
        }
    }

    pub fn close_instance_admission(&self) -> bool {
        self.instance_admission.close()
    }

    pub fn instance_admission(&self) -> &InstanceAdmission {
        &self.instance_admission
    }

    pub fn instance_admission_closed(&self) -> bool {
        self.instance_admission.is_closed()
    }

    pub fn terminated(&self) -> VertxError {
        self.owner.terminated()
    }

    fn ensure_admitted(&self, phase: Phase) -> Result<()> {
        if self.instance_admission_closed() {
            Err(VertxError::VertxClosed)
        } else if self.cancel.is_cancelled() || phase == Phase::Stopping {
            Err(self.terminated())
        } else {
            Ok(())
        }
    }

    // A poisoned registry stays closed to new work. During teardown we can
    // still take owned entries and release them outside the lock.
    fn cleanup_state(&self) -> std::sync::MutexGuard<'_, ScopeState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn lock_failures(&self) -> impl Iterator<Item = VertxError> {
        [
            ("work_scope", self.state.is_poisoned()),
            (
                "service_supervision",
                self.service
                    .get()
                    .is_some_and(|service| service.is_poisoned()),
            ),
            (
                "ordered_blocking",
                self.blocking_poisoned.load(Ordering::Acquire),
            ),
        ]
        .into_iter()
        .filter_map(|(component, poisoned)| {
            poisoned.then_some(VertxError::LockPoisoned { component })
        })
    }

    fn admit(&self) -> Result<std::sync::MutexGuard<'_, ScopeState>> {
        let state = self.state.lock().map_err(|_| VertxError::LockPoisoned {
            component: "work_scope",
        })?;
        self.ensure_admitted(state.phase)?;
        Ok(state)
    }

    pub fn ensure_open(&self) -> Result<()> {
        drop(self.admit()?);
        Ok(())
    }

    // Registry probes and inserts share the stop check. Cancellation and any
    // resource destruction that can wake tasks happen after this call returns.
    pub fn with_admission<T>(
        &self,
        operation: impl FnOnce(ScopeAdmission<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut state = self.admit()?;
        operation(ScopeAdmission {
            resources: &mut state.resources,
            tracker: &self.tracker,
        })
    }

    pub fn register_task(self: &Arc<Self>, id: TaskId) -> Result<TaskRegistration> {
        let mut state = self.admit()?;
        Ok(self.track_task(&mut state, id))
    }

    pub fn register_critical(
        self: &Arc<Self>,
        id: TaskId,
        deployment: &crate::Deployment,
        context: crate::ContextId,
        name: Arc<str>,
    ) -> Result<(TaskRegistration, CriticalTaskRegistration)> {
        let mut state = self.admit()?;
        if state.phase != Phase::Starting {
            return Err(VertxError::ContextMismatch);
        }
        let member = self
            .service
            .get_or_init(|| Arc::new(Supervisor::new(deployment, context)))
            .register(id, name)?;
        Ok((self.track_task(&mut state, id), member))
    }

    fn track_task(self: &Arc<Self>, state: &mut ScopeState, id: TaskId) -> TaskRegistration {
        state.tasks.register(id);
        TaskRegistration {
            scope: Arc::downgrade(self),
            id,
            _token: self.tracker.token(),
        }
    }

    pub fn attach_task(&self, id: TaskId, handle: AbortHandle) {
        let abort = self.cleanup_state().tasks.attach(id, &handle);
        if abort {
            handle.abort();
        }
    }

    pub fn admit_blocking(&self, cleanup: bool) -> Result<TaskTrackerToken> {
        let state = self.state.lock().map_err(|_| VertxError::LockPoisoned {
            component: "work_scope",
        })?;
        // Only the stop callback may submit cleanup work after the scope stops.
        if !(cleanup && state.phase == Phase::Stopping) {
            self.ensure_admitted(state.phase)?;
        }
        Ok(self.blocking.token())
    }

    pub fn register_child(&self, child: &Arc<DeploymentScope>) -> Result<()> {
        let mut state = self.admit()?;
        assert!(
            state.children.insert(child.id, child.clone()).is_none(),
            "duplicate child deployment"
        );
        Ok(())
    }

    pub fn forget_finished_child(&self, id: DeploymentId) {
        let removed = {
            let mut state = self.cleanup_state();
            // A stopping parent keeps completed children for its cleanup result.
            if self.ensure_admitted(state.phase).is_ok() {
                state.children.remove(&id)
            } else {
                None
            }
        };
        drop(removed);
    }

    pub fn take_children(&self) -> Vec<Arc<DeploymentScope>> {
        let children = std::mem::take(&mut self.cleanup_state().children);
        let mut children: Vec<_> = children.into_values().collect();
        children.sort_unstable_by_key(|scope| scope.id.0);
        children
    }

    pub fn is_running(&self) -> bool {
        let Ok(state) = self.state.lock() else {
            return false;
        };
        state.phase == Phase::Running && self.ensure_admitted(state.phase).is_ok()
    }

    pub fn try_mark_running(&self) -> bool {
        let Ok(mut state) = self.state.lock() else {
            return false;
        };
        if state.phase == Phase::Starting
            && self.ensure_admitted(state.phase).is_ok()
            && self.service.get().is_none_or(|service| service.start())
        {
            state.phase = Phase::Running;
            drop(state);
            if let Some(service) = self.service.get() {
                service.notify();
            }
            true
        } else {
            false
        }
    }

    pub fn begin_stop(&self) {
        {
            let mut state = self.cleanup_state();
            if let Some(service) = self.service.get() {
                service.stop();
            }
            self.stopping.store(true, Ordering::Release);
            state.phase = Phase::Stopping;
        }
        if let Some(service) = self.service.get() {
            service.notify();
        }
        // Closing trackers and cancelling the token can wake other tasks.
        self.tracker.close();
        self.blocking.close();
        self.cancel.cancel();
    }

    pub fn forget_resource(&self, id: ResourceId) {
        let removed = self.cleanup_state().resources.remove(&id);
        drop(removed);
    }

    /// The scope has stopped admitting resources before lifecycle cleanup calls this.
    pub fn unregister_resources(&self) {
        let registrations = std::mem::take(&mut self.cleanup_state().resources);
        for registration in registrations.into_values() {
            registration.unregister();
        }
    }

    pub async fn drain_tasks(&self, grace: Duration) {
        if !grace.is_zero()
            && tokio::time::timeout(grace, self.tracker.wait())
                .await
                .is_ok()
        {
            return;
        }
        self.abort_tasks();
        self.tracker.wait().await;
    }

    pub fn abort_tasks(&self) {
        let tasks = self.cleanup_state().tasks.take_abort_handles();
        for task in tasks {
            task.abort();
        }
    }

    pub async fn wait_blocking(&self) {
        self.blocking.wait().await;
    }
}

pub(crate) struct TaskRegistration {
    scope: Weak<WorkScope>,
    id: TaskId,
    _token: TaskTrackerToken,
}

impl Drop for TaskRegistration {
    fn drop(&mut self) {
        if let Some(scope) = self.scope.upgrade() {
            let handle = scope.cleanup_state().tasks.remove(self.id);
            drop(handle);
        }
    }
}

#[cfg(test)]
mod tests;
