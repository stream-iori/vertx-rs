use crate::deployment::DeploymentScope;
use crate::diagnostics::TaskRecord;
use crate::eventbus::SubscriptionRegistration;
use crate::task::{ActiveTasks, TaskAbortHandle};
use crate::tcp::ListenerRegistration;
use crate::{ContextId, DeploymentId, Result, TaskId, VertxError};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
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
            Self::Deployment(id) => VertxError::DeploymentTerminated(id),
        }
    }
}

/// Ownership metadata for a resource that may outlive its execution target.
#[derive(Clone)]
pub(crate) struct ResourceOwner {
    pub context_id: ContextId,
    scope_owner: ScopeOwner,
    scope: Weak<WorkScope>,
}

impl ResourceOwner {
    pub fn new(context_id: ContextId, scope: &Arc<WorkScope>) -> Self {
        Self {
            context_id,
            scope_owner: scope.owner,
            scope: Arc::downgrade(scope),
        }
    }

    pub fn scope(&self) -> Result<Arc<WorkScope>> {
        self.scope.upgrade().ok_or_else(|| self.terminated())
    }

    pub fn terminated(&self) -> VertxError {
        self.scope_owner.terminated()
    }

    pub fn forget_resource(&self, id: ResourceId) {
        if let Some(scope) = self.scope.upgrade() {
            scope.forget_resource(id);
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct InstanceAdmission(Arc<AtomicU8>);

#[repr(u8)]
enum InstancePhase {
    Open = 0,
    Draining,
    Closed,
}

impl InstanceAdmission {
    pub(crate) fn close(&self) -> bool {
        self.0.swap(InstancePhase::Closed as u8, Ordering::AcqRel) != InstancePhase::Closed as u8
    }

    pub fn begin_draining(&self) {
        self.0
            .compare_exchange(
                InstancePhase::Open as u8,
                InstancePhase::Draining as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .expect("draining starts only after claiming instance shutdown");
    }

    pub fn ensure_open_for_ingress(&self) -> Result<()> {
        match self.0.load(Ordering::Acquire) {
            phase if phase == InstancePhase::Open as u8 => Ok(()),
            phase if phase == InstancePhase::Draining as u8 => Err(VertxError::VertxDraining),
            _ => Err(VertxError::VertxClosed),
        }
    }

    #[inline]
    pub fn is_closed(&self) -> bool {
        self.0.load(Ordering::Acquire) == InstancePhase::Closed as u8
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct ResourceId(pub(crate) u64);

impl ResourceId {
    pub fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

pub(crate) enum ResourceRegistration {
    Subscription(SubscriptionRegistration),
    Listener(ListenerRegistration),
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
    blocking_waiters: HashMap<TaskId, TaskRecord>,
    resources: HashMap<ResourceId, ResourceRegistration>,
    children: HashMap<DeploymentId, Arc<DeploymentScope>>,
}

pub(crate) struct ScopeAdmission<'a> {
    resources: &'a mut HashMap<ResourceId, ResourceRegistration>,
    tracker: &'a TaskTracker,
}

impl ScopeAdmission<'_> {
    pub fn register_resource(&mut self, id: ResourceId, registration: ResourceRegistration) {
        assert!(
            self.resources.insert(id, registration).is_none(),
            "duplicate resource ID"
        );
    }

    pub fn track(&self) -> TaskTrackerToken {
        self.tracker.token()
    }
}
pub(crate) struct WorkScope {
    pub owner: ScopeOwner,
    pub cancel: CancellationToken,
    pub stopping: Arc<AtomicBool>,
    instance_admission: InstanceAdmission,
    state: Mutex<ScopeState>,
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
            cancel,
            stopping: Arc::new(AtomicBool::new(false)),
            instance_admission,
            state: Mutex::new(ScopeState {
                phase,
                tasks: ActiveTasks::default(),
                blocking_waiters: HashMap::new(),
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

    fn admit(&self) -> Result<std::sync::MutexGuard<'_, ScopeState>> {
        let state = self.state.lock().unwrap();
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
        state.tasks.register(id);
        Ok(TaskRegistration {
            scope: Arc::downgrade(self),
            id,
            _token: self.tracker.token(),
        })
    }

    pub fn attach_task(&self, id: TaskId, handle: TaskAbortHandle) {
        let abort = self.state.lock().unwrap().tasks.attach(id, &handle);
        if abort {
            handle.abort();
        }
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
            let mut state = self.state.lock().unwrap();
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
        let children = std::mem::take(&mut self.state.lock().unwrap().children);
        let mut children: Vec<_> = children.into_values().collect();
        children.sort_unstable_by_key(|scope| scope.id.0);
        children
    }

    pub fn forget_resource(&self, id: ResourceId) {
        let removed = self.state.lock().unwrap().resources.remove(&id);
        drop(removed);
    }

    /// The scope has stopped admitting resources before lifecycle cleanup calls this.
    pub fn unregister_resources(&self) {
        let registrations = std::mem::take(&mut self.state.lock().unwrap().resources);
        for registration in registrations.into_values() {
            match registration {
                ResourceRegistration::Subscription(registration) => registration.unregister(),
                ResourceRegistration::Listener(registration) => {
                    registration.unregister();
                }
            }
        }
    }

    // A caller can retain an unpolled waiter indefinitely. Only admitted jobs
    // may hold the tracker that shutdown joins.
    fn blocking_state(&self, cleanup: bool) -> Result<std::sync::MutexGuard<'_, ScopeState>> {
        let state = self.state.lock().unwrap();
        if !(cleanup && state.phase == Phase::Stopping) {
            self.ensure_admitted(state.phase)?;
        }
        Ok(state)
    }

    pub fn register_blocking_wait(&self, record: TaskRecord, cleanup: bool) -> Result<()> {
        let mut state = self.blocking_state(cleanup)?;
        assert!(state.blocking_waiters.insert(record.id, record).is_none());
        Ok(())
    }

    pub fn take_blocking_wait(&self, id: TaskId) -> Option<TaskRecord> {
        self.state.lock().unwrap().blocking_waiters.remove(&id)
    }

    pub fn admit_blocking(&self, cleanup: bool) -> Result<TaskTrackerToken> {
        let _state = self.blocking_state(cleanup)?;
        Ok(self.blocking.token())
    }

    pub fn try_mark_running(&self) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.phase == Phase::Starting && self.ensure_admitted(state.phase).is_ok() {
            state.phase = Phase::Running;
            true
        } else {
            false
        }
    }

    pub fn request_stop(&self) {
        {
            let mut state = self.state.lock().unwrap();
            self.stopping.store(true, Ordering::Release);
            state.phase = Phase::Stopping;
        }
        // Closing trackers and cancelling the token can wake other tasks.
        self.tracker.close();
        self.blocking.close();
        self.cancel.cancel();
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
        let tasks = self.state.lock().unwrap().tasks.take_abort_handles();
        for task in tasks {
            task.abort();
        }
    }

    pub async fn wait_blocking(&self) {
        // Ordinary admission is closed. Retire diagnostics outside the lock,
        // both before invoking stop and after its cleanup window ends.
        let waiting = std::mem::take(&mut self.state.lock().unwrap().blocking_waiters);
        drop(waiting);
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
            let handle = scope.state.lock().unwrap().tasks.remove(self.id);
            drop(handle);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{DeploymentId, TaskId, WorkScope};
    use crate::TaskHandle;
    use crate::task::TaskControl;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    use tokio::sync::oneshot;

    #[derive(Default)]
    struct AbortProbe(AtomicBool);

    impl TaskControl for AbortProbe {
        fn abort(&self) {
            self.0.store(true, Ordering::Relaxed);
        }

        fn is_finished(&self) -> bool {
            false
        }
    }

    #[rstest::rstest]
    #[case::cooperative(Duration::from_secs(2))]
    #[case::immediate(Duration::ZERO)]
    #[tokio::test(start_paused = true)]
    async fn draining_honors_grace_and_waits_for_task_exit(#[case] grace: Duration) {
        let scope = Arc::new(WorkScope::instance());
        let id = TaskId::next();
        let registration = scope.register_task(id).unwrap();
        let probe = Arc::new(AbortProbe::default());
        let task = TaskHandle::<()>::from_channel(id, oneshot::channel().1, probe.clone());
        scope.attach_task(id, task.abort_handle());
        scope.request_stop();

        let drain = scope.drain_tasks(grace);
        tokio::pin!(drain);
        assert!(futures::poll!(&mut drain).is_pending());
        if !grace.is_zero() {
            let tick = Duration::from_millis(1);
            tokio::time::advance(grace - tick).await;
            assert!(futures::poll!(&mut drain).is_pending());
            assert!(!probe.0.load(Ordering::Relaxed));
            tokio::time::advance(2 * tick).await;
            assert!(futures::poll!(&mut drain).is_pending());
        }
        assert!(probe.0.load(Ordering::Relaxed));

        drop(registration);
        drain.await;
    }

    #[test]
    fn instance_closure_reaches_deployment_admission_before_cancellation() {
        let instance = WorkScope::instance();
        let deployment = instance.deployment(DeploymentId::next());
        assert!(instance.close_instance_admission());
        assert!(!instance.close_instance_admission());
        assert!(!deployment.cancel.is_cancelled());
        assert!(matches!(
            instance.admit(),
            Err(crate::VertxError::VertxClosed)
        ));
        assert!(matches!(
            deployment.admit(),
            Err(crate::VertxError::VertxClosed)
        ));
        assert!(!deployment.try_mark_running());
        assert!(deployment.admit_blocking(true).is_err());

        deployment.request_stop();
        assert!(deployment.admit_blocking(false).is_err());
        assert!(deployment.admit_blocking(true).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn draining_aborts_a_late_handle_but_ignores_completed_tasks() {
        let scope = Arc::new(WorkScope::instance().deployment(DeploymentId::next()));
        let pending = TaskId::next();
        let finished = TaskId::next();
        let registration = scope.register_task(pending).unwrap();
        drop(scope.register_task(finished).unwrap());
        scope.request_stop();
        let grace = Duration::from_secs(2);
        let drain = scope.drain_tasks(grace);
        tokio::pin!(drain);
        assert!(futures::poll!(&mut drain).is_pending());
        tokio::time::advance(grace).await;
        assert!(futures::poll!(&mut drain).is_pending());

        let pending_probe = Arc::new(AbortProbe::default());
        let pending_handle =
            TaskHandle::<()>::from_channel(pending, oneshot::channel().1, pending_probe.clone());
        scope.attach_task(pending, pending_handle.abort_handle());
        assert!(pending_probe.0.load(Ordering::Relaxed));

        let finished_probe = Arc::new(AbortProbe::default());
        let finished_handle =
            TaskHandle::<()>::from_channel(finished, oneshot::channel().1, finished_probe.clone());
        scope.attach_task(finished, finished_handle.abort_handle());
        assert!(!finished_probe.0.load(Ordering::Relaxed));
        drop(registration);
        drain.await;
    }
}
