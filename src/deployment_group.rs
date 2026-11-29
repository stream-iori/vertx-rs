use crate::{Deployment, Result, VertxError};
use futures::future::join_all;
use std::time::Duration;

/// One or more deployments started by a single deploy call.
/// Dropping the group detaches its handles. The owning scopes track cleanup.
#[derive(Clone, Debug)]
pub struct DeploymentGroup {
    members: Vec<Deployment>,
    wait_timeout: Duration,
}

impl DeploymentGroup {
    pub(crate) fn new(members: Vec<Deployment>, wait_timeout: Duration) -> Self {
        Self {
            members,
            wait_timeout,
        }
    }

    /// Borrows all deployments in startup order.
    pub fn members(&self) -> &[Deployment] {
        &self.members
    }

    /// Borrows the member when the group contains exactly one deployment.
    pub fn single_member(&self) -> Option<&Deployment> {
        match self.members.as_slice() {
            [member] => Some(member),
            _ => None,
        }
    }

    /// Requests stopping every member without waiting.
    pub fn request_stop(&self) {
        request_stop_all(&self.members);
    }

    /// Requests stopping and waits up to one shared shutdown wait timeout.
    /// On timeout, use [`Self::wait_stopped`] to continue waiting for cleanup.
    /// Waiting from a member or one of its direct children returns
    /// [`VertxError::WouldDeadlock`] before requesting shutdown.
    pub async fn stop(&self) -> Result<()> {
        self.check_waiter()?;
        self.request_stop();
        tokio::time::timeout(self.wait_timeout, self.wait())
            .await
            .map_err(|_| VertxError::ShutdownTimeout(self.wait_timeout))?
    }

    /// Waits for every member. Returns a single member's cleanup error directly,
    /// or collects errors with their member IDs in startup order.
    /// Waiting from a member or its direct child returns [`VertxError::WouldDeadlock`].
    pub async fn wait_stopped(&self) -> Result<()> {
        self.check_waiter()?;
        self.wait().await
    }

    fn check_waiter(&self) -> Result<()> {
        self.members.iter().try_for_each(Deployment::check_waiter)
    }

    async fn wait(&self) -> Result<()> {
        if let Some(member) = self.single_member() {
            return member.wait().await;
        }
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
    join_all(deployments.iter().map(|deployment| async move {
        deployment
            .wait()
            .await
            .map_err(|cause| VertxError::DeploymentCleanupFailed {
                deployment_id: deployment.id(),
                cause: Box::new(cause),
            })
    }))
    .await
    .into_iter()
    .filter_map(Result::err)
    .collect()
}
