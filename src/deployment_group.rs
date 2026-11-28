use crate::{Deployment, Result, VertxError};
use futures::future::join_all;
use std::time::Duration;

/// The deployments started together by one multi-instance operation.
/// Dropping the group detaches its handles. The owning scopes track cleanup.
#[derive(Clone, Debug)]
pub struct DeploymentGroup {
    members: Vec<Deployment>,
    grace: Duration,
}

impl DeploymentGroup {
    pub(crate) fn new(members: Vec<Deployment>, grace: Duration) -> Self {
        Self { members, grace }
    }

    /// Borrows all deployments in startup order.
    pub fn members(&self) -> &[Deployment] {
        &self.members
    }

    /// Requests stopping every member without waiting.
    pub fn request_stop(&self) {
        request_stop_all(&self.members);
    }

    /// Requests stopping and waits up to one shared shutdown grace period.
    /// On timeout, use [`Self::wait_stopped`] to continue waiting for cleanup.
    /// Waiting from a member or one of its descendants returns
    /// [`VertxError::WouldDeadlock`] before requesting shutdown.
    pub async fn stop(&self) -> Result<()> {
        self.check_waiter()?;
        self.request_stop();
        tokio::time::timeout(self.grace, self.wait())
            .await
            .map_err(|_| VertxError::ShutdownTimeout(self.grace))?
    }

    /// Waits for every member and returns any cleanup failures in startup order.
    /// Waiting from a member or a descendant returns [`VertxError::WouldDeadlock`].
    pub async fn wait_stopped(&self) -> Result<()> {
        self.check_waiter()?;
        self.wait().await
    }

    fn check_waiter(&self) -> Result<()> {
        self.members.iter().try_for_each(Deployment::check_waiter)
    }

    async fn wait(&self) -> Result<()> {
        let errors = cleanup_failures(&self.members).await;
        if errors.is_empty() {
            Ok(())
        } else {
            Err(VertxError::CleanupFailed(errors))
        }
    }
}

pub(crate) fn request_stop_all(deployments: &[Deployment]) {
    for deployment in deployments {
        deployment.request_stop();
    }
}

pub(crate) async fn cleanup_failures(deployments: &[Deployment]) -> Vec<VertxError> {
    join_all(deployments.iter().map(Deployment::wait))
        .await
        .into_iter()
        .filter_map(Result::err)
        .collect()
}
