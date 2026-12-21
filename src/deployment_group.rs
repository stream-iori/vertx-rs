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

    /// Returns a sorted snapshot of distinct TCP addresses currently registered
    /// by members of this group. Stopped members and child deployments are excluded.
    /// Returns [`VertxError::LockPoisoned`] if the listener registry is poisoned.
    pub fn tcp_addrs(&self) -> Result<Vec<std::net::SocketAddr>> {
        for member in &self.members {
            if let Ok(ctx) = member.context()
                && let Some(group_id) = ctx.group_id()
            {
                return ctx.tcp_listeners().group_addrs(group_id);
            }
        }
        Ok(Vec::new())
    }

    /// Number of deployments.
    pub fn len(&self) -> usize {
        self.members.len()
    }

    /// True when no deployments were started.
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// Visits members in startup order.
    pub fn iter(&self) -> std::slice::Iter<'_, Deployment> {
        self.members.iter()
    }

    /// Requests stop of all members immediately.
    pub fn begin_stop(&self) {
        begin_stop_all(&self.members);
    }

    /// Starts stopping the group on first poll and observes cleanup.
    pub fn stop(&self) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        let group = self.clone();
        async move {
            group
                .members
                .iter()
                .map(Deployment::id)
                .try_for_each(Deployment::check_waiter)?;
            group.begin_stop();
            group.wait_stopped().await
        }
    }

    /// Observes each member's cleanup without requesting stop. Returns a single member's error directly,
    /// or collects errors with their member IDs in startup order.
    /// Waiting from a member or its direct child returns [`VertxError::WouldDeadlock`].
    pub fn wait_stopped(&self) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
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
        if let [member] = self.members.as_slice() {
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

pub(crate) fn begin_stop_all(deployments: &[Deployment]) {
    for deployment in deployments {
        deployment.begin_stop();
    }
}

pub(crate) async fn cleanup_failures(deployments: &[Deployment]) -> Vec<VertxError> {
    join_all(deployments.iter().map(|deployment| async move {
        deployment
            .wait()
            .await
            .map_err(|cause| deployment.id().cleanup_error(cause))
    }))
    .await
    .into_iter()
    .filter_map(Result::err)
    .collect()
}

impl IntoIterator for DeploymentGroup {
    type Item = Deployment;
    type IntoIter = std::vec::IntoIter<Deployment>;
    fn into_iter(self) -> Self::IntoIter {
        self.members.into_iter()
    }
}

impl<'a> IntoIterator for &'a DeploymentGroup {
    type Item = &'a Deployment;
    type IntoIter = std::slice::Iter<'a, Deployment>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}
