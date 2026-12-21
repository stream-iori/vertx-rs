use super::lifecycle::{drive_local, drive_worker};
use super::submission::PendingDeployment;
use super::{Vertx, VertxInner};
use crate::context::Context;
use crate::deployment::DeploymentName;
use crate::deployment_group::{begin_stop_all, cleanup_failures};
use crate::scope::ResourceId;
use crate::{
    Deployment, DeploymentGroup, DeploymentId, Result, TaskId, Verticle, VertxError, WorkerVerticle,
};
use std::any::type_name;
use std::future::Future;
use std::mem::DropGuard;
use std::sync::{Arc, Weak};

macro_rules! deployment_methods {
    ($ty:ty, $owner:ident => $instance:expr, $parent:expr) => {
        impl $ty {
            /// Captures the instance and parent now. Submission occurs on first poll.
            pub fn deployment_builder(&self) -> DeploymentBuilder {
                let $owner = self;
                DeploymentBuilder {
                    instance: Arc::downgrade(&$instance.inner),
                    parent: $parent,
                    name: None,
                }
            }

            /// Starts an existing Send Verticle on an EventLoop.
            /// See [`DeploymentBuilder::deploy`] for ownership and cancellation.
            pub fn deploy<V: Verticle + Send>(
                &self,
                verticle: V,
            ) -> impl Future<Output = Result<Deployment>> + Send + 'static + use<V> {
                self.deployment_builder().deploy(verticle)
            }

            /// Starts a Worker Verticle. See [`DeploymentBuilder::deploy_worker`].
            pub fn deploy_worker<V: WorkerVerticle>(
                &self,
                verticle: V,
            ) -> impl Future<Output = Result<Deployment>> + Send + 'static + use<V> {
                self.deployment_builder().deploy_worker(verticle)
            }
        }
    };
}
deployment_methods!(Vertx, vertx => vertx, None);
deployment_methods!(crate::EventLoopContext, ctx => ctx.vertx(), ctx.deployment_id());
deployment_methods!(crate::WorkerContext, ctx => ctx.vertx(), ctx.deployment_id());

impl Vertx {
    /// Returns stoppable handles for running root and child deployments in ID order.
    /// A deployment may begin stopping after it was observed.
    /// If the registry is poisoned, only independently verified running
    /// deployments are included. Runtime shutdown reports the lock failure.
    pub fn deployments(&self) -> Vec<Deployment> {
        let scopes: Vec<_> = self.inner.deployment_registry().values().cloned().collect();
        let mut running: Vec<_> = scopes
            .iter()
            .filter_map(|scope| scope.running_handle())
            .collect();
        running.sort_unstable_by_key(|deployment| deployment.id().0);
        running
    }

    /// Looks up a running deployment that has not begun stopping.
    /// This works even when diagnostics are disabled. Returns `None` if the
    /// deployment's running state cannot be verified. Shutdown reports registry failures.
    pub fn deployment(&self, id: DeploymentId) -> Option<Deployment> {
        let scope = self.inner.deployment_registry().get(&id).cloned()?;
        scope.running_handle()
    }
}

/// Configuration for one deployment or batch, bound to its original parent.
#[must_use = "choose a deployment operation to submit work"]
pub struct DeploymentBuilder {
    name: Option<Arc<str>>,
    instance: Weak<VertxInner>,
    parent: Option<DeploymentId>,
}

impl DeploymentBuilder {
    /// Overrides the display name for every member and skips the Verticle name hook.
    /// Blank names are rejected at submission. Names need not be unique.
    pub fn name(mut self, name: impl Into<Arc<str>>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Starts an existing Verticle on an EventLoop and returns its deployment.
    /// The Verticle is Send, and its lifecycle futures may be local.
    /// Use [`Self::deploy_with_factory`] to construct a Verticle on the EventLoop.
    ///
    /// Parent ownership is captured when the builder is created. Submission occurs on first poll. Keep the
    /// [`Vertx`] instance alive while waiting for startup.
    /// Dropping the waiter after submission requests cleanup.
    pub fn deploy<V>(
        self,
        verticle: V,
    ) -> impl Future<Output = Result<Deployment>> + Send + 'static + use<V>
    where
        V: Verticle + Send,
    {
        self.deploy_with_factory(move || verticle)
    }

    /// Constructs and starts a Verticle on its target EventLoop.
    /// The closure is Send, and the Verticle and its lifecycle futures may be local.
    /// Parent ownership and submission follow [`Self::deploy`].
    pub async fn deploy_with_factory<F, V>(self, factory: F) -> Result<Deployment>
    where
        F: FnOnce() -> V + Send + 'static,
        V: Verticle,
    {
        self.instance()?
            .submit_local(
                self.parent,
                None,
                DeploymentName::new(type_name::<V>(), self.name),
                factory,
            )?
            .wait_ready()
            .await
    }

    /// Worker version of [`Self::deploy`]. The Verticle and its futures are Send.
    pub async fn deploy_worker<V>(self, verticle: V) -> Result<Deployment>
    where
        V: WorkerVerticle,
    {
        self.instance()?
            .submit_worker(
                self.parent,
                DeploymentName::new(type_name::<V>(), self.name),
                move || verticle,
            )?
            .wait_ready()
            .await
    }

    /// Constructs and starts Verticles in order on their target EventLoops.
    /// The closure receives the zero-based index and can capture shared configuration.
    /// Members listening on the same IP and port zero share an ephemeral
    /// TCP port. Read the bound addresses with [`DeploymentGroup::tcp_addrs`].
    /// A zero count returns [`VertxError::InvalidOptions`].
    /// All members use the parent captured when the builder is created, as in [`Self::deploy`].
    /// If submission or startup of any member fails, even in a batch of one,
    /// [`VertxError::BatchDeploymentFailed`] retains the cause and any errors
    /// from rolling back previously started members.
    pub async fn deploy_many<F, V>(self, count: usize, factory: F) -> Result<DeploymentGroup>
    where
        F: Fn(usize) -> V + Send + Sync + 'static,
        V: Verticle,
    {
        self.instance()?;
        let group_id = ResourceId::next();
        let factory = Arc::new(factory);
        let submissions = (0..count).map(|index| {
            let factory = factory.clone();
            self.instance()?.submit_local(
                self.parent,
                Some(group_id),
                DeploymentName::new(type_name::<V>(), self.name.clone()),
                move || factory(index),
            )
        });
        deploy_group(submissions).await
    }

    /// Worker version of [`Self::deploy_many`]. Each member has its own execution.
    pub async fn deploy_many_workers<F, V>(
        self,
        count: usize,
        factory: F,
    ) -> Result<DeploymentGroup>
    where
        F: Fn(usize) -> V + Send + Sync + 'static,
        V: WorkerVerticle,
    {
        self.instance()?;
        let factory = Arc::new(factory);
        let submissions = (0..count).map(|index| {
            let factory = factory.clone();
            self.instance()?.submit_worker(
                self.parent,
                DeploymentName::new(type_name::<V>(), self.name.clone()),
                move || factory(index),
            )
        });
        deploy_group(submissions).await
    }

    fn instance(&self) -> Result<Arc<VertxInner>> {
        if self
            .name
            .as_ref()
            .is_some_and(|name| name.trim().is_empty())
        {
            return Err(VertxError::InvalidOptions(
                "deployment name is empty".into(),
            ));
        }
        self.instance.upgrade().ok_or(VertxError::VertxClosed)
    }
}

impl VertxInner {
    fn submit_local<F, V>(
        self: &Arc<Self>,
        parent_id: Option<DeploymentId>,
        group_id: Option<ResourceId>,
        name: DeploymentName,
        factory: F,
    ) -> Result<PendingDeployment>
    where
        F: FnOnce() -> V + Send + 'static,
        V: Verticle,
    {
        let loops = &self.executors.event_loops;
        self.submit_deployment(parent_id, name, |scope, submission| {
            let loop_id = loops.pick();
            let ctx = Context::new_event_loop(loop_id, self, Some(scope), group_id);
            let deployment = ctx.deployment().expect("deployment context");
            let task_id = TaskId::next();
            loops.spawn_pinned(loop_id, task_id, move || async move {
                // Frame creation is deferred to the owning EventLoop.
                let task = submission.protect(|submission| {
                    ctx.wrap(task_id, drive_local(ctx.clone(), factory, submission))
                })?;
                task.await
            })?;
            Ok(deployment)
        })
    }

    fn submit_worker<F, V>(
        self: &Arc<Self>,
        parent_id: Option<DeploymentId>,
        name: DeploymentName,
        factory: F,
    ) -> Result<PendingDeployment>
    where
        F: FnOnce() -> V + Send + 'static,
        V: WorkerVerticle,
    {
        self.submit_deployment(parent_id, name, |scope, submission| {
            let ctx = Context::new_worker(self, scope);
            let deployment = ctx.deployment().expect("deployment context");
            let task_id = TaskId::next();
            let future = ctx.wrap(task_id, drive_worker(ctx.clone(), factory, submission))?;
            ctx.spawn_worker(task_id, future)?;
            Ok(deployment)
        })
    }
}

async fn deploy_group(
    submissions: impl ExactSizeIterator<Item = Result<PendingDeployment>>,
) -> Result<DeploymentGroup> {
    let count = submissions.len();
    if count == 0 {
        return Err(VertxError::InvalidOptions(
            "deployment count must be positive".into(),
        ));
    }
    let mut members = DropGuard::new(Vec::<Deployment>::new(), |members| begin_stop_all(&members));
    for submission in submissions {
        let deployment = match submission {
            Ok(pending) => pending.wait_ready().await,
            Err(error) => Err(error),
        };
        match deployment {
            Ok(deployment) => members.push(deployment),
            Err(cause) => {
                begin_stop_all(&members);
                let members = DropGuard::dismiss(members);
                let rollback = cleanup_failures(&members).await;
                return Err(VertxError::BatchDeploymentFailed {
                    cause: Box::new(cause),
                    rollback,
                });
            }
        }
    }
    Ok(DeploymentGroup::new(DropGuard::dismiss(members)))
}
