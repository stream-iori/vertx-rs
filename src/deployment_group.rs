use crate::task::wait_with_context_check;
use crate::{Deployment, Result, VertxError};
use futures::future::join_all;
use std::future::Future;

/// One or more deployments started by a single deploy call.
/// Dropping the group detaches its handles. The owning scopes track cleanup.
#[derive(Clone, Debug)]
pub struct DeploymentGroup {
    members: Vec<Deployment>,
}

impl DeploymentGroup {
    pub(crate) fn new(members: Vec<Deployment>) -> Self {
        Self { members }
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

    /// Requests stopping every member at the call and returns the cleanup future.
    /// Dropping the future leaves cleanup running.
    /// Waiting from a member or one of its direct children returns
    /// [`VertxError::WouldDeadlock`] after stopping has already been requested.
    pub fn stop(&self) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        request_stop_all(&self.members);
        self.stopped()
    }

    /// Observes each member's cleanup without requesting stop. Returns a single member's error directly,
    /// or collects errors with their member IDs in startup order.
    /// Waiting from a member or its direct child returns [`VertxError::WouldDeadlock`].
    pub fn stopped(&self) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        let group = self.clone();
        async move {
            wait_with_context_check(
                || {
                    group
                        .members
                        .iter()
                        .map(Deployment::id)
                        .try_for_each(Deployment::check_waiter)
                },
                group.wait(),
            )
            .await
        }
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
