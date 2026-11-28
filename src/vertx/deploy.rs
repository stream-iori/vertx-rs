use super::lifecycle::{ReadySender, drive_local, drive_worker};
use super::{Vertx, VertxHandle, VertxInner};
use crate::context::Context;
use crate::deployment::DeploymentScope;
use crate::deployment_group::{cleanup_failures, request_stop_all};
use crate::diagnostics::DeploymentStage;
use crate::{
    Deployment, DeploymentGroup, DeploymentId, DeploymentOptions, Result, TaskId, Verticle,
    VertxError, WorkerVerticle,
};
use std::future::Future;
use std::mem::DropGuard;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

impl Vertx {
    /// Starts a Verticle. See [`VertxHandle::deploy`] for ownership and readiness.
    pub fn deploy<F, V>(
        &self,
        factory: F,
    ) -> impl Future<Output = Result<Deployment>> + Send + 'static + use<F, V>
    where
        F: FnOnce() -> V + Send + 'static,
        V: Verticle,
    {
        self.handle().deploy(factory)
    }

    /// Starts a Worker Verticle. See [`VertxHandle::deploy_worker`].
    pub fn deploy_worker<F, V>(
        &self,
        factory: F,
    ) -> impl Future<Output = Result<Deployment>> + Send + 'static + use<F, V>
    where
        F: FnOnce() -> V + Send + 'static,
        V: WorkerVerticle,
    {
        self.handle().deploy_worker(factory)
    }

    /// Starts a group of Verticles. See [`VertxHandle::deploy_with`].
    pub fn deploy_with<F, V, C>(
        &self,
        factory: F,
        options: DeploymentOptions<C>,
    ) -> impl Future<Output = Result<DeploymentGroup>> + Send + 'static + use<F, V, C>
    where
        F: Fn(Arc<C>) -> V + Send + Sync + 'static,
        V: Verticle,
        C: Send + Sync + 'static,
    {
        self.handle().deploy_with(factory, options)
    }

    /// Starts a group of Worker Verticles. See [`VertxHandle::deploy_worker_with`].
    pub fn deploy_worker_with<F, V, C>(
        &self,
        factory: F,
        options: DeploymentOptions<C>,
    ) -> impl Future<Output = Result<DeploymentGroup>> + Send + 'static + use<F, V, C>
    where
        F: Fn(Arc<C>) -> V + Send + Sync + 'static,
        V: WorkerVerticle,
        C: Send + Sync + 'static,
    {
        self.handle().deploy_worker_with(factory, options)
    }
}

impl VertxHandle {
    /// Constructs a Verticle on its assigned EventLoop and awaits its start.
    /// The factory is Send. The constructed Verticle and its futures can be non-Send.
    ///
    /// A call from a deployment of this instance captures that deployment as parent.
    /// Other calls create a root deployment. Submission occurs on first poll.
    /// Keep a `Vertx` owner alive while waiting for startup.
    /// Stopping a parent cancels and cleans up its children before its stop callback.
    /// Dropping the waiter after submission requests cleanup of the new deployment.
    pub fn deploy<F, V>(
        &self,
        factory: F,
    ) -> impl Future<Output = Result<Deployment>> + Send + 'static + use<F, V>
    where
        F: FnOnce() -> V + Send + 'static,
        V: Verticle,
    {
        let parent_id = self.current_context().and_then(|ctx| ctx.deployment_id());
        let vertx = self.clone();
        async move {
            let pending = vertx.instance()?.submit_local(parent_id, factory)?;
            pending.wait_ready().await
        }
    }

    /// Constructs a Worker Verticle and awaits its start. The same Context's
    /// polls are serialized and may run on different Worker threads.
    /// Ownership and cancellation follow [`Self::deploy`].
    pub fn deploy_worker<F, V>(
        &self,
        factory: F,
    ) -> impl Future<Output = Result<Deployment>> + Send + 'static + use<F, V>
    where
        F: FnOnce() -> V + Send + 'static,
        V: WorkerVerticle,
    {
        let parent_id = self.current_context().and_then(|ctx| ctx.deployment_id());
        let vertx = self.clone();
        async move {
            let pending = vertx.instance()?.submit_worker(parent_id, factory)?;
            pending.wait_ready().await
        }
    }

    /// Starts instances sequentially with shared typed configuration.
    /// All instances use the parent captured at the call, as in [`Self::deploy`].
    /// On failure, the operation waits for rollback and retains cleanup errors.
    /// Dropping the waiter requests rollback in the background.
    pub fn deploy_with<F, V, C>(
        &self,
        factory: F,
        options: DeploymentOptions<C>,
    ) -> impl Future<Output = Result<DeploymentGroup>> + Send + 'static + use<F, V, C>
    where
        F: Fn(Arc<C>) -> V + Send + Sync + 'static,
        V: Verticle,
        C: Send + Sync + 'static,
    {
        let parent_id = self.current_context().and_then(|ctx| ctx.deployment_id());
        let vertx = self.clone();
        async move {
            let grace = vertx.instance()?.lifetime.shutdown_grace;
            let factory = Arc::new(factory);
            deploy_group(options, grace, |config| {
                let factory = factory.clone();
                vertx
                    .instance()?
                    .submit_local(parent_id, move || factory(config))
            })
            .await
        }
    }

    /// Worker version of [`Self::deploy_with`]. Each member has its own Worker Context.
    pub fn deploy_worker_with<F, V, C>(
        &self,
        factory: F,
        options: DeploymentOptions<C>,
    ) -> impl Future<Output = Result<DeploymentGroup>> + Send + 'static + use<F, V, C>
    where
        F: Fn(Arc<C>) -> V + Send + Sync + 'static,
        V: WorkerVerticle,
        C: Send + Sync + 'static,
    {
        let parent_id = self.current_context().and_then(|ctx| ctx.deployment_id());
        let vertx = self.clone();
        async move {
            let grace = vertx.instance()?.lifetime.shutdown_grace;
            let factory = Arc::new(factory);
            deploy_group(options, grace, |config| {
                let factory = factory.clone();
                vertx
                    .instance()?
                    .submit_worker(parent_id, move || factory(config))
            })
            .await
        }
    }
}

impl VertxInner {
    fn submit_local<F, V>(
        self: &Arc<Self>,
        parent_id: Option<DeploymentId>,
        factory: F,
    ) -> Result<PendingDeployment>
    where
        F: FnOnce() -> V + Send + 'static,
        V: Verticle,
    {
        let loops = &self.executors.event_loops;
        self.submit_deployment(parent_id, |scope, ready| {
            let loop_id = loops.pick();
            let ctx = Context::new_event_loop(loop_id, self, Some(scope));
            let deployment = ctx.deployment().expect("deployment context");
            let task_id = TaskId::next();
            loops.spawn_pinned(loop_id, task_id, move || {
                ctx.wrap(task_id, drive_local(ctx.clone(), factory, ready))
            })?;
            Ok(deployment)
        })
    }

    fn submit_worker<F, V>(
        self: &Arc<Self>,
        parent_id: Option<DeploymentId>,
        factory: F,
    ) -> Result<PendingDeployment>
    where
        F: FnOnce() -> V + Send + 'static,
        V: WorkerVerticle,
    {
        self.submit_deployment(parent_id, |scope, ready| {
            let ctx = Context::new_worker(self, scope);
            let deployment = ctx.deployment().expect("deployment context");
            let task_id = TaskId::next();
            let future = ctx.wrap(task_id, drive_worker(ctx.clone(), factory, ready));
            ctx.spawn_worker(task_id, future)?;
            Ok(deployment)
        })
    }

    fn submit_deployment(
        &self,
        parent_id: Option<DeploymentId>,
        submit: impl FnOnce(Arc<DeploymentScope>, ReadySender) -> Result<Deployment>,
    ) -> Result<PendingDeployment> {
        let diagnostics = &self.services.diagnostics;
        let id = DeploymentId::next();
        let (started, ready) = oneshot::channel();
        let scope = {
            let mut deployments = self.deployments.lock().unwrap();
            self.lifetime
                .scope
                .instance_admission()
                .ensure_open_for_ingress()?;
            let scope = if let Some(parent_id) = parent_id {
                let parent = deployments
                    .get(&parent_id)
                    .ok_or(VertxError::DeploymentTerminated(parent_id))?;
                let child = Arc::new(DeploymentScope::new_child(id, parent));
                parent.work.register_child(&child)?;
                child
            } else {
                Arc::new(DeploymentScope::new(id, &self.lifetime.scope))
            };
            diagnostics.record_deployment(id, parent_id, DeploymentStage::Queued);
            deployments.insert(id, scope.clone());
            scope
        };
        diagnostics.trace_deployment(id, parent_id, DeploymentStage::Queued);

        // Both shutdown paths can see this scope even before the executor accepts it.
        match submit(scope.clone(), started) {
            Ok(deployment) => Ok(PendingDeployment {
                deployment: Some(deployment),
                ready,
            }),
            Err(error) => {
                diagnostics.deployment(id, parent_id, DeploymentStage::Stopped);
                self.forget_deployment(id);
                scope.finish(Err(error.clone()));
                Err(error)
            }
        }
    }
}

struct PendingDeployment {
    deployment: Option<Deployment>,
    ready: oneshot::Receiver<Result<()>>,
}

impl PendingDeployment {
    async fn wait_ready(mut self) -> Result<Deployment> {
        (&mut self.ready)
            .await
            .map_err(|_| VertxError::StartFailed("lifecycle driver terminated".into()))??;
        Ok(self
            .deployment
            .take()
            .expect("pending deployment owns its handle"))
    }
}

impl Drop for PendingDeployment {
    fn drop(&mut self) {
        if let Some(deployment) = &self.deployment {
            deployment.request_stop();
        }
    }
}

async fn deploy_group<C>(
    options: DeploymentOptions<C>,
    grace: Duration,
    submit: impl Fn(Arc<C>) -> Result<PendingDeployment>,
) -> Result<DeploymentGroup> {
    let config = options.shared_config();
    let mut members = DropGuard::new(Vec::<Deployment>::new(), |members| {
        request_stop_all(&members)
    });
    for _ in 0..options.instances_count().get() {
        let deployment = match submit(config.clone()) {
            Ok(pending) => pending.wait_ready().await,
            Err(error) => Err(error),
        };
        match deployment {
            Ok(deployment) => members.push(deployment),
            Err(cause) => {
                request_stop_all(&members);
                let members = DropGuard::dismiss(members);
                let rollback = cleanup_failures(&members).await;
                return Err(VertxError::DeploymentFailed {
                    cause: Box::new(cause),
                    rollback,
                });
            }
        }
    }
    Ok(DeploymentGroup::new(DropGuard::dismiss(members), grace))
}

#[cfg(test)]
mod tests {
    use crate::{Result, Verticle, Vertx, VertxError, VertxHandle};
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn close_waits_for_a_registered_submission_to_fail() {
        let vertx = Vertx::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .build()
            .unwrap();
        let (registered, ready) = oneshot::channel();
        let (fail, release) = std::sync::mpsc::channel();
        let submitter = vertx.clone();
        let submission = std::thread::spawn(move || {
            submitter.inner.submit_deployment(None, |_, _| {
                registered.send(()).unwrap();
                release.recv().unwrap();
                Err(VertxError::Other("executor rejected submission".into()))
            })
        });
        ready.await.unwrap();
        vertx.request_close().unwrap();
        let closed = vertx.wait_closed();
        tokio::pin!(closed);
        assert!(futures::poll!(&mut closed).is_pending());
        assert_eq!(vertx.diagnostics().active_deployments, 1);
        fail.send(()).unwrap();
        assert!(matches!(
            submission.join().unwrap(),
            Err(VertxError::Other(_))
        ));
        assert!(
            matches!(closed.await, Err(VertxError::CleanupFailed(errors))
                if matches!(errors.as_slice(), [VertxError::Other(error)] if error == "executor rejected submission")
            )
        );
        assert_eq!(vertx.diagnostics().active_deployments, 0);
    }

    #[tokio::test]
    async fn parent_stop_covers_child_registered_before_executor_submission() {
        struct Parent;
        impl Verticle for Parent {
            async fn start(&mut self, _: VertxHandle) -> Result<()> {
                Ok(())
            }
        }

        let vertx = Vertx::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .build()
            .unwrap();
        let parent = vertx.deploy(|| Parent).await.unwrap();
        let id = parent.id();
        let (registered, ready) = oneshot::channel();
        let (fail, release) = std::sync::mpsc::channel();
        let submitter = vertx.clone();
        let submission = std::thread::spawn(move || {
            submitter.inner.submit_deployment(Some(id), |_, _| {
                registered.send(()).unwrap();
                release.recv().unwrap();
                Err(VertxError::Other("child submission failed".into()))
            })
        });
        ready.await.unwrap();
        parent.request_stop();
        let stopped = parent.wait_stopped();
        tokio::pin!(stopped);
        assert!(futures::poll!(&mut stopped).is_pending());
        fail.send(()).unwrap();
        assert!(matches!(
            submission.join().unwrap(),
            Err(VertxError::Other(_))
        ));
        assert!(
            matches!(stopped.await, Err(VertxError::Other(reason)) if reason == "child submission failed")
        );
        assert_eq!(vertx.diagnostics().active_deployments, 0);
        vertx.close().await.unwrap();
    }
}
