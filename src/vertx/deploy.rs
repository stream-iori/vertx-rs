use super::lifecycle::{drive_local, drive_worker};
use super::submission::PendingDeployment;
use super::{Vertx, VertxInner};
use crate::context::Context;
use crate::deployment_group::{begin_stop_all, cleanup_failures};
use crate::{
    Deployment, DeploymentGroup, DeploymentId, Result, TaskId, Verticle, VertxError, WorkerVerticle,
};
use std::future::Future;
use std::mem::DropGuard;
use std::sync::{Arc, Weak};

macro_rules! deployment_methods {
    ($ty:ty) => {
        impl $ty {
            /// Starts an existing Verticle on an EventLoop and returns its deployment.
            /// The Verticle is Send, and its lifecycle futures may be local.
            /// Use [`Self::deploy_with_factory`] to construct a Verticle on the EventLoop.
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
                self.deploy_with_factory(move || verticle)
            }

            /// Constructs and starts a Verticle on its target EventLoop.
            /// The closure is Send, and the Verticle and its lifecycle futures may be local.
            /// Parent ownership and submission follow [`Self::deploy`].
            pub fn deploy_with_factory<F, V>(
                &self,
                factory: F,
            ) -> impl Future<Output = Result<Deployment>> + Send + 'static + use<F, V>
            where
                F: FnOnce() -> V + Send + 'static,
                V: Verticle,
            {
                self.deployment_target().deploy_with_factory(factory)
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

            /// Initializes a Worker deployment with an owned context and a Send future.
            /// Parent ownership and submission follow [`Self::deploy`].
            ///
            /// ```compile_fail,E0277
            /// fn invalid(vertx: &vertx_rs::Vertx) {
            ///     let _deployment = vertx.deploy_worker_with_start(|_| async {
            ///         let value = std::rc::Rc::new(1);
            ///         tokio::task::yield_now().await;
            ///         drop(value);
            ///         Ok(())
            ///     });
            /// }
            /// ```
            pub fn deploy_worker_with_start<F, Fut>(
                &self,
                start: F,
            ) -> impl Future<Output = Result<Deployment>> + Send + 'static + use<F, Fut>
            where
                F: FnOnce(crate::WorkerContext) -> Fut + Send + 'static,
                Fut: Future<Output = Result<()>> + Send + 'static,
            {
                self.deploy_worker(WorkerInitializer(Some(start)))
            }

            /// Constructs and starts Verticles in order on their target EventLoops.
            /// The closure receives the zero-based index and can capture shared configuration.
            /// A zero count returns [`VertxError::InvalidOptions`].
            /// All members use the parent captured at the call, as in [`Self::deploy`].
            /// If submission or startup of any member fails, even in a batch of one,
            /// [`VertxError::BatchDeploymentFailed`] retains the cause and any errors
            /// from rolling back previously started members.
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
            pub fn deploy_workers<F, V>(
                &self,
                count: usize,
                factory: F,
            ) -> impl Future<Output = Result<DeploymentGroup>> + Send + 'static + use<F, V>
            where
                F: Fn(usize) -> V + Send + Sync + 'static,
                V: WorkerVerticle,
            {
                self.deployment_target().deploy_workers(count, factory)
            }

            /// Initializes an EventLoop deployment with an async closure.
            pub fn deploy_with_start<F>(
                &self,
                start: F,
            ) -> impl Future<Output = Result<Deployment>> + Send + 'static + use<F>
            where
                F: for<'a> AsyncFnOnce(&'a crate::EventLoopContext) -> Result<()> + Send + 'static,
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
child_target!(crate::EventLoopContext);
child_target!(crate::WorkerContext);
deployment_methods!(Vertx);
deployment_methods!(crate::EventLoopContext);
deployment_methods!(crate::WorkerContext);

struct Initializer<F>(Option<F>);
impl<F> Verticle for Initializer<F>
where
    F: for<'a> AsyncFnOnce(&'a crate::EventLoopContext) -> Result<()> + 'static,
{
    async fn start(&mut self, ctx: &crate::EventLoopContext) -> Result<()> {
        self.0.take().expect("initialized once")(ctx).await
    }
}

struct WorkerInitializer<F>(Option<F>);

impl<F, Fut> WorkerVerticle for WorkerInitializer<F>
where
    F: FnOnce(crate::WorkerContext) -> Fut + Send + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    async fn start(&mut self, ctx: &crate::WorkerContext) -> Result<()> {
        let start = self.0.take().expect("initialized once");
        start(crate::WorkerContext::new(
            ctx.ctx.clone(),
            ctx.vertx().clone(),
        ))
        .await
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

    async fn deploy_with_factory<F, V>(self, factory: F) -> Result<Deployment>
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

    async fn deploy_workers<F, V>(self, count: usize, factory: F) -> Result<DeploymentGroup>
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
        self.submit_deployment(parent_id, |scope, submission| {
            let loop_id = loops.pick();
            let ctx = Context::new_event_loop(loop_id, self, Some(scope));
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
        factory: F,
    ) -> Result<PendingDeployment>
    where
        F: FnOnce() -> V + Send + 'static,
        V: WorkerVerticle,
    {
        self.submit_deployment(parent_id, |scope, submission| {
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
