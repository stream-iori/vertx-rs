use super::lifecycle::{ReadySender, drive_local, drive_worker};
use super::{Vertx, VertxInner};
use crate::context::Context;
use crate::deployment::DeploymentScope;
use crate::deployment_group::{cleanup_failures, request_stop_all};
use crate::diagnostics::DeploymentStage;
use crate::{
    Deployment, DeploymentGroup, DeploymentId, Result, TaskId, Verticle, VertxError, WorkerVerticle,
};
use std::future::Future;
use std::mem::DropGuard;
use std::sync::{Arc, Weak};
use tokio::sync::oneshot;

macro_rules! deployment_methods {
    ($ty:ty) => {
        impl $ty {
            /// Starts an existing Verticle on an EventLoop and returns its deployment.
            /// The Verticle is Send, and its lifecycle futures may be local.
            /// Use [`Self::deploy_local`] to construct a Verticle on the EventLoop.
            ///
            /// Parent ownership is captured at the call. Submission occurs on first poll. Keep the
            /// `VertxRuntime` owner alive while waiting for startup.
            /// Dropping the waiter after submission requests cleanup.
            pub fn deploy<V>(
                &self,
                verticle: V,
            ) -> impl Future<Output = Result<Deployment>> + Send + 'static + use<V>
            where
                V: Verticle + Send,
            {
                self.deploy_local(move || verticle)
            }

            /// Constructs and starts a Verticle on its target EventLoop.
            /// The closure is Send, and the Verticle and its lifecycle futures may be local.
            /// Parent ownership and submission follow [`Self::deploy`].
            pub fn deploy_local<F, V>(
                &self,
                factory: F,
            ) -> impl Future<Output = Result<Deployment>> + Send + 'static + use<F, V>
            where
                F: FnOnce() -> V + Send + 'static,
                V: Verticle,
            {
                self.deployment_target().deploy_local(factory)
            }

            /// Worker version of [`Self::deploy`]. The Verticle and its futures are Send.
            pub fn deploy_worker<V>(
                &self,
                verticle: V,
            ) -> impl Future<Output = Result<Deployment>> + Send + 'static + use<V>
            where
                V: WorkerVerticle,
            {
                self.deployment_target().deploy_worker(verticle)
            }

            /// Constructs and starts Verticles in order on their target EventLoops.
            /// The closure receives the zero-based index and can capture shared configuration.
            /// A zero count returns [`VertxError::InvalidOptions`].
            /// All members use the parent captured at the call, as in [`Self::deploy`].
            /// For multiple members, an invalid parent is returned as the cause of
            /// [`VertxError::DeploymentFailed`].
            /// Startup failure waits for rollback and retains cleanup errors. With one
            /// instance, the error is returned directly, as in [`Self::deploy`].
            pub fn deploy_many<F, V>(
                &self,
                count: usize,
                factory: F,
            ) -> impl Future<Output = Result<DeploymentGroup>> + Send + 'static + use<F, V>
            where
                F: Fn(usize) -> V + Send + Sync + 'static,
                V: Verticle,
            {
                self.deployment_target().deploy_many(count, factory)
            }

            /// Worker version of [`Self::deploy_many`]. Each member has its own execution.
            pub fn deploy_worker_many<F, V>(
                &self,
                count: usize,
                factory: F,
            ) -> impl Future<Output = Result<DeploymentGroup>> + Send + 'static + use<F, V>
            where
                F: Fn(usize) -> V + Send + Sync + 'static,
                V: WorkerVerticle,
            {
                self.deployment_target().deploy_worker_many(count, factory)
            }

            /// Initializes an EventLoop deployment with an async closure.
            pub fn deploy_fn<F>(
                &self,
                start: F,
            ) -> impl Future<Output = Result<Deployment>> + Send + 'static + use<F>
            where
                F: for<'a> AsyncFnOnce(&'a crate::LocalContext) -> Result<()> + Send + 'static,
            {
                self.deploy(Initializer(Some(start)))
            }
        }
    };
}
impl Vertx {
    fn deployment_target(&self) -> DeploymentTarget {
        DeploymentTarget {
            instance: Arc::downgrade(&self.inner),
            parent: None,
        }
    }
}
macro_rules! child_target {
    ($ty:ty) => {
        impl $ty {
            fn deployment_target(&self) -> DeploymentTarget {
                DeploymentTarget {
                    instance: Arc::downgrade(&self.vertx().inner),
                    parent: self.deployment_id(),
                }
            }
        }
    };
}
child_target!(crate::LocalContext);
child_target!(crate::WorkerContext);
deployment_methods!(Vertx);
deployment_methods!(crate::LocalContext);
deployment_methods!(crate::WorkerContext);

struct Initializer<F>(Option<F>);
impl<F> Verticle for Initializer<F>
where
    F: for<'a> AsyncFnOnce(&'a crate::LocalContext) -> Result<()> + 'static,
{
    async fn start(&mut self, ctx: &crate::LocalContext) -> Result<()> {
        self.0.take().expect("initialized once")(ctx).await
    }
}

struct DeploymentTarget {
    instance: Weak<VertxInner>,
    parent: Option<DeploymentId>,
}

impl DeploymentTarget {
    fn instance(&self) -> Result<Arc<VertxInner>> {
        self.instance.upgrade().ok_or(VertxError::VertxClosed)
    }

    async fn deploy_local<F, V>(self, factory: F) -> Result<Deployment>
    where
        F: FnOnce() -> V + Send + 'static,
        V: Verticle,
    {
        self.instance()?
            .submit_local(self.parent, factory)?
            .wait_ready()
            .await
    }

    async fn deploy_worker<V>(self, verticle: V) -> Result<Deployment>
    where
        V: WorkerVerticle,
    {
        self.instance()?
            .submit_worker(self.parent, move || verticle)?
            .wait_ready()
            .await
    }

    async fn deploy_many<F, V>(self, count: usize, factory: F) -> Result<DeploymentGroup>
    where
        F: Fn(usize) -> V + Send + Sync + 'static,
        V: Verticle,
    {
        self.instance()?;
        let factory = Arc::new(factory);
        let submissions = (0..count).map(|index| {
            let factory = factory.clone();
            self.instance()?
                .submit_local(self.parent, move || factory(index))
        });
        deploy_group(submissions).await
    }

    async fn deploy_worker_many<F, V>(self, count: usize, factory: F) -> Result<DeploymentGroup>
    where
        F: Fn(usize) -> V + Send + Sync + 'static,
        V: WorkerVerticle,
    {
        self.instance()?;
        let factory = Arc::new(factory);
        let submissions = (0..count).map(|index| {
            let factory = factory.clone();
            self.instance()?
                .submit_worker(self.parent, move || factory(index))
        });
        deploy_group(submissions).await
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
            let vertx = Vertx {
                inner: self.clone(),
            };
            loops.spawn_pinned(loop_id, task_id, move || {
                ctx.wrap(task_id, drive_local(ctx.clone(), vertx, factory, ready))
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
            let vertx = Vertx {
                inner: self.clone(),
            };
            let future = ctx.wrap(task_id, drive_worker(ctx.clone(), vertx, factory, ready));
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
                let child = Arc::new(DeploymentScope::new_child(id, parent)?);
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

async fn deploy_group(
    submissions: impl ExactSizeIterator<Item = Result<PendingDeployment>>,
) -> Result<DeploymentGroup> {
    let count = submissions.len();
    if count == 0 {
        return Err(VertxError::InvalidOptions(
            "deployment count must be positive".into(),
        ));
    }
    let mut members = DropGuard::new(Vec::<Deployment>::new(), |members| {
        request_stop_all(&members)
    });
    for submission in submissions {
        let deployment = match submission {
            Ok(pending) => pending.wait_ready().await,
            Err(error) => Err(error),
        };
        match deployment {
            Ok(deployment) => members.push(deployment),
            Err(cause) if count == 1 => return Err(cause),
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
    Ok(DeploymentGroup::new(DropGuard::dismiss(members)))
}

#[cfg(test)]
mod tests {
    use crate::{Result, Verticle, VertxError};
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn close_waits_for_a_registered_submission_to_fail() {
        let runtime = crate::VertxRuntime::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .build()
            .unwrap();
        let vertx = runtime.vertx();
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
        let closed = runtime.close();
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
            async fn start(&mut self, _vertx: &crate::LocalContext) -> Result<()> {
                Ok(())
            }
        }

        let runtime = crate::VertxRuntime::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .build()
            .unwrap();
        let vertx = runtime.vertx();
        let parent = vertx.deploy(Parent).await.unwrap();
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
        let stopped = parent.stop();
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
        runtime.close().await.unwrap();
    }
}
