//! A service has a fixed set of critical tasks, registered during startup.
//! The watch channel only wakes readers. They always read the latest state
//! under the mutex, so notifications delivered out of order cannot rewind it.
use super::Deployment;
use crate::task::wait_with_context_check;
use crate::{ContextId, DeploymentId, Result, TaskId, VertxError};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};
use tokio::sync::{oneshot, watch};

/// A single-use readiness signal for a critical task. Dropping it while
/// continuing to run reports [`ServiceExitReason::ReadinessAbandoned`].
#[must_use = "call mark_ready once initialization succeeds"]
pub struct ServiceReady(pub(crate) oneshot::Sender<()>);

impl ServiceReady {
    /// Confirms this task is ready. Returns TaskCancelled if it already exited.
    pub fn mark_ready(self) -> Result<()> {
        self.0.send(()).map_err(|_| VertxError::TaskCancelled)
    }
}

/// Why supervision completed. A failure does not stop a running deployment.
#[derive(Clone, Debug)]
pub enum ServiceExitReason {
    /// A long-lived task returned success before shutdown.
    UnexpectedReturn,
    /// The task returned an application error.
    Failed(VertxError),
    /// Polling or dropping the task panicked.
    Panicked(String),
    /// A critical task was explicitly aborted.
    Cancelled,
    /// The executor lost the task without delivering an outcome.
    ExecutorFailed,
    /// The task dropped its readiness signal and continued running.
    ReadinessAbandoned,
    /// All critical tasks finished during orderly shutdown.
    Stopped,
}

/// The first service failure, or completion of an orderly stop.
#[derive(Clone, Debug)]
pub struct ServiceExit {
    /// Owning deployment.
    pub deployment_id: DeploymentId,
    /// Captured business name.
    pub deployment_name: Arc<str>,
    /// Logical execution context.
    pub context_id: ContextId,
    /// Failing task, absent for orderly shutdown.
    pub task_id: Option<TaskId>,
    /// Diagnostic task name, absent for orderly shutdown.
    pub task_name: Option<Arc<str>>,
    /// Terminal observation.
    pub reason: ServiceExitReason,
}

/// Service readiness is independent of deployment startup and cleanup.
#[derive(Clone, Debug)]
pub enum ServiceStatus {
    /// Waiting for startup and all listed tasks to confirm readiness.
    Waiting(Vec<TaskId>),
    /// Startup succeeded and all critical tasks confirmed readiness.
    Ready,
    /// Shutdown started and critical tasks are draining.
    Stopping,
    /// A failure was observed. The application chooses how to recover.
    Failed(Arc<ServiceExit>),
    /// All critical tasks have stopped without a failure.
    Stopped(Arc<ServiceExit>),
}

pub(crate) type ServiceSlot = Arc<OnceLock<Supervisor>>;

#[derive(Debug)]
struct Member {
    name: Arc<str>,
    ready: bool,
    finished: bool,
}

#[derive(Debug, Default)]
struct State {
    started: bool,
    stopping: bool,
    tasks: BTreeMap<TaskId, Member>,
    exit: Option<Arc<ServiceExit>>,
}

#[derive(Debug)]
pub(crate) struct Supervisor {
    deployment_id: DeploymentId,
    deployment_name: Arc<str>,
    context_id: ContextId,
    state: Mutex<State>,
    changed: watch::Sender<()>,
}

impl Supervisor {
    pub fn new(deployment: &Deployment, context_id: ContextId) -> Self {
        Self {
            deployment_id: deployment.id(),
            deployment_name: deployment.name().into(),
            context_id,
            state: Mutex::default(),
            changed: watch::channel(()).0,
        }
    }

    pub fn task_name(&self, id: TaskId) -> Option<Arc<str>> {
        self.state
            .lock()
            .unwrap()
            .tasks
            .get(&id)
            .map(|task| task.name.clone())
    }

    pub fn register(&self, id: TaskId, name: Arc<str>) {
        self.state.lock().unwrap().tasks.insert(
            id,
            Member {
                name,
                ready: false,
                finished: false,
            },
        );
    }

    // Called under the admission lock. Only notify after unlocking.
    pub fn start(&self) -> bool {
        let mut state = self.state.lock().unwrap();
        state.started = state.exit.is_none() && !state.stopping;
        state.started
    }

    pub fn stop(&self) {
        let mut state = self.state.lock().unwrap();
        state.stopping = true;
        self.check_stopped(&mut state);
    }

    fn check_stopped(&self, state: &mut State) {
        if state.stopping && state.exit.is_none() && state.tasks.values().all(|task| task.finished)
        {
            state.exit = Some(self.exit(None, None, ServiceExitReason::Stopped));
        }
    }

    pub fn notify(&self) {
        self.changed.send_replace(());
    }

    pub fn ready(&self, id: TaskId) {
        self.state.lock().unwrap().tasks.get_mut(&id).unwrap().ready = true;
        self.notify();
    }

    fn exit(
        &self,
        task_id: Option<TaskId>,
        task_name: Option<Arc<str>>,
        reason: ServiceExitReason,
    ) -> Arc<ServiceExit> {
        Arc::new(ServiceExit {
            deployment_id: self.deployment_id,
            deployment_name: self.deployment_name.clone(),
            context_id: self.context_id,
            task_id,
            task_name,
            reason,
        })
    }

    // Returns true when a failure should interrupt a still-pending start.
    pub fn record(&self, id: TaskId, reason: ServiceExitReason) -> bool {
        let mut state = self.state.lock().unwrap();
        let task = state.tasks.get_mut(&id).unwrap();
        task.finished = !matches!(reason, ServiceExitReason::ReadinessAbandoned);
        let name = task.name.clone();
        let expected = matches!(reason, ServiceExitReason::Stopped)
            || state.stopping
                && matches!(
                    reason,
                    ServiceExitReason::UnexpectedReturn
                        | ServiceExitReason::ReadinessAbandoned
                        | ServiceExitReason::Cancelled
                );
        if state.exit.is_none() && !expected {
            state.exit = Some(self.exit(Some(id), Some(name), reason));
        }
        self.check_stopped(&mut state);
        let interrupt = !state.started && !state.stopping && state.exit.is_some();
        drop(state);
        self.notify();
        interrupt
    }

    fn status(&self) -> ServiceStatus {
        let state = self.state.lock().unwrap();
        if let Some(exit) = &state.exit {
            return if matches!(exit.reason, ServiceExitReason::Stopped) {
                ServiceStatus::Stopped(exit.clone())
            } else {
                ServiceStatus::Failed(exit.clone())
            };
        }
        if state.stopping {
            return ServiceStatus::Stopping;
        }
        let pending: Vec<_> = state
            .tasks
            .iter()
            .filter_map(|(&id, task)| (!task.ready).then_some(id))
            .collect();
        if state.started && pending.is_empty() {
            ServiceStatus::Ready
        } else {
            ServiceStatus::Waiting(pending)
        }
    }
}

impl Deployment {
    /// Returns None for a deployment without critical tasks.
    pub fn service_status(&self) -> Option<ServiceStatus> {
        self.service.get().map(Supervisor::status)
    }

    /// Waits for current readiness. A failed or stopping service returns an error.
    /// Cancelling this wait leaves the service running. Unsupervised deployments
    /// return [`VertxError::NotSupervised`]. Self-waits return WouldDeadlock.
    pub fn wait_service_ready(&self) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        let id = self.id;
        self.observe(move |status| match status {
            ServiceStatus::Ready => Some(Ok(())),
            ServiceStatus::Waiting(_) => None,
            ServiceStatus::Failed(exit) => Some(Err(VertxError::ServiceFailed(exit))),
            _ => Some(Err(VertxError::DeploymentUnavailable(id))),
        })
    }

    /// Waits for the first failure or orderly service stop, even after cleanup.
    /// This is repeatable and cancellation safe. Use [`Self::wait_stopped`] for
    /// deployment cleanup. Unsupervised deployments return NotSupervised.
    pub fn wait_service_exit(
        &self,
    ) -> impl Future<Output = Result<Arc<ServiceExit>>> + Send + 'static + use<> {
        self.observe(|status| match status {
            ServiceStatus::Failed(exit) | ServiceStatus::Stopped(exit) => Some(Ok(exit)),
            _ => None,
        })
    }

    fn observe<T: Send + 'static, F: Fn(ServiceStatus) -> Option<Result<T>> + Send + 'static>(
        &self,
        select: F,
    ) -> impl Future<Output = Result<T>> + Send + 'static + use<T, F> {
        let service = self.service.clone();
        let id = self.id;
        wait_with_context_check(move || Self::check_waiter(id), async move {
            let supervisor = service.get().ok_or(VertxError::NotSupervised(id))?;
            let mut updates = supervisor.changed.subscribe();
            loop {
                if let Some(result) = select(supervisor.status()) {
                    return result;
                }
                updates.changed().await.expect("supervisor owns the sender");
            }
        })
    }
}
