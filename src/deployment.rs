use crate::context::{Context, ContextData};
pub use crate::deployment_group::DeploymentGroup;
use crate::scope::WorkScope;
use crate::task::{wait_for_completion, wait_with_context_check};
use crate::{Result, VertxError};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use tokio::sync::watch;

/// Process-unique deployment identifier, assigned before the factory runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DeploymentId(pub(crate) u64);
static NEXT: AtomicU64 = AtomicU64::new(1);
impl DeploymentId {
    pub(crate) fn next() -> Self {
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}
impl std::fmt::Display for DeploymentId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "deployment#{}", self.0)
    }
}

/// Dropping this handle leaves the deployment running under its owning scope.
/// Await [`Self::stop`] to stop it and observe cleanup.
#[derive(Clone, Debug)]
pub struct Deployment {
    id: DeploymentId,
    target: Weak<ContextData>,
    done: watch::Receiver<Option<Result<()>>>,
}

impl Deployment {
    pub(crate) fn new(ctx: &Context, scope: &DeploymentScope) -> Self {
        Self {
            id: scope.id,
            target: ctx.downgrade(),
            done: scope.done.subscribe(),
        }
    }

    /// Returns the stable ID used in diagnostics and error reports.
    pub fn id(&self) -> DeploymentId {
        self.id
    }

    /// Requests stop immediately, including from inside this deployment.
    pub fn begin_stop(&self) {
        if let Some(data) = self.target.upgrade() {
            Context::from_data(data).scope().begin_stop();
        }
    }

    /// Requests stop on first poll and awaits cleanup. Use begin_stop for self-stop.
    pub fn stop(&self) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        let deployment = self.clone();
        async move {
            Self::check_waiter(deployment.id)?;
            deployment.begin_stop();
            deployment.wait_stopped().await
        }
    }

    /// Observes cleanup without requesting stop. Returns the recorded result even
    /// after the deployment has been removed from the instance. Waiting from this
    /// deployment or a direct child returns [`VertxError::WouldDeadlock`].
    pub fn wait_stopped(&self) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        let id = self.id;
        wait_with_context_check(move || Self::check_waiter(id), self.wait())
    }

    #[cfg(test)]
    fn context(&self) -> Result<Context> {
        self.target
            .upgrade()
            .map(Context::from_data)
            .ok_or(VertxError::DeploymentUnavailable(self.id))
    }

    pub(crate) fn check_waiter(id: DeploymentId) -> Result<()> {
        if Context::current().is_some_and(|ctx| ctx.is_deployment_or_direct_child(id)) {
            return Err(VertxError::WouldDeadlock);
        }
        Ok(())
    }

    pub(crate) fn wait(&self) -> impl Future<Output = Result<()>> + use<> {
        wait_for_stop(self.done.clone())
    }
}

pub(crate) struct DeploymentScope {
    pub id: DeploymentId,
    pub work: Arc<WorkScope>,
    parent: Option<ParentDeployment>,
    done: watch::Sender<Option<Result<()>>>,
}

struct ParentDeployment {
    id: DeploymentId,
    scope: Weak<DeploymentScope>,
}

impl DeploymentScope {
    pub fn new(id: DeploymentId, instance: &WorkScope) -> Self {
        Self {
            id,
            work: Arc::new(instance.deployment(id)),
            parent: None,
            done: watch::channel(None).0,
        }
    }

    pub fn new_child(id: DeploymentId, parent: &Arc<Self>) -> Result<Self> {
        if parent.parent.is_some() {
            return Err(VertxError::DeploymentDepthExceeded(parent.id));
        }
        let mut child = Self::new(id, &parent.work);
        child.parent = Some(ParentDeployment {
            id: parent.id,
            scope: Arc::downgrade(parent),
        });
        Ok(child)
    }

    pub fn parent_id(&self) -> Option<DeploymentId> {
        self.parent.as_ref().map(|parent| parent.id)
    }

    pub fn finish(&self, outcome: Result<()>) {
        if let Some(parent) = self
            .parent
            .as_ref()
            .and_then(|parent| parent.scope.upgrade())
        {
            parent.work.forget_finished_child(self.id);
        }
        self.done.send_replace(Some(outcome));
    }

    pub fn wait(&self) -> impl Future<Output = Result<()>> + use<> {
        wait_for_stop(self.done.subscribe())
    }
}

fn wait_for_stop(done: watch::Receiver<Option<Result<()>>>) -> impl Future<Output = Result<()>> {
    wait_for_completion(done, || {
        VertxError::Other("deployment completion closed".into())
    })
}

#[cfg(test)]
mod tests;
