//! Own a deployment registration until the lifecycle driver takes over.
//! Both the submitting thread and a deferred EventLoop command can fail first.
use super::{Vertx, VertxInner};
use crate::deployment::{DeploymentName, DeploymentScope};
use crate::diagnostics::DeploymentStage;
use crate::error::panic_error;
use crate::{Deployment, DeploymentId, Result, VertxError};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;

pub(super) type ReadySender = oneshot::Sender<Result<()>>;

impl VertxInner {
    pub(super) fn submit_deployment(
        self: &Arc<Self>,
        parent_id: Option<DeploymentId>,
        name: DeploymentName,
        submit: impl FnOnce(Arc<DeploymentScope>, Arc<Submission>) -> Result<Deployment>,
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
                    .ok_or(VertxError::DeploymentUnavailable(parent_id))?;
                let child = Arc::new(DeploymentScope::new_child(id, parent, name)?);
                parent.work.register_child(&child)?;
                child
            } else {
                Arc::new(DeploymentScope::new(id, &self.lifetime.scope, name))
            };
            diagnostics.record_deployment(&scope, DeploymentStage::Queued);
            deployments.insert(id, scope.clone());
            scope
        };
        let submission = Arc::new(Submission {
            instance: self.clone(),
            scope: scope.clone(),
            ready: Mutex::new(Some(started)),
        });
        let deployment = submission.protect(|submission| {
            diagnostics.trace_deployment(&scope, DeploymentStage::Queued);
            submit(scope, submission)
        })?;
        Ok(PendingDeployment {
            deployment: Some(deployment),
            ready,
        })
    }

    pub(crate) fn forget_deployment(&self, id: DeploymentId) {
        let removed = self.deployments.lock().unwrap().remove(&id);
        drop(removed);
    }
}

// The submitter and the executor can race. Taking the readiness sender transfers
// responsibility for finishing this registration to exactly one of them.
pub(super) struct Submission {
    instance: Arc<VertxInner>,
    scope: Arc<DeploymentScope>,
    ready: Mutex<Option<ReadySender>>,
}

impl Submission {
    // Retain the guard through unwinding so the original error wins over
    // the fallback for a driver dropped before its first poll.
    pub(super) fn protect<T>(
        self: Arc<Self>,
        submit: impl FnOnce(Arc<Self>) -> Result<T>,
    ) -> Result<T> {
        catch_unwind(AssertUnwindSafe(|| submit(self.clone())))
            .unwrap_or_else(|payload| Err(panic_error(payload)))
            .inspect_err(|error| self.fail(error))
    }

    pub(super) fn start(self: Arc<Self>) -> (Vertx, ReadySender) {
        let ready = self
            .ready
            .lock()
            .unwrap()
            .take()
            .expect("driver starts once");
        (
            Vertx {
                inner: self.instance.clone(),
            },
            ready,
        )
    }

    fn fail(&self, error: &VertxError) {
        let ready = self.ready.lock().unwrap().take();
        if let Some(ready) = ready {
            self.instance
                .services
                .diagnostics
                .deployment(&self.scope, DeploymentStage::Stopped);
            self.instance.forget_deployment(self.scope.id);
            self.scope.finish(Err(error.clone()));
            let _ = ready.send(Err(error.clone()));
        }
    }
}

impl Drop for Submission {
    fn drop(&mut self) {
        // A queued command can be discarded before the driver's first poll.
        if self.ready.get_mut().unwrap().is_some() {
            self.fail(&VertxError::DeploymentStartFailed(
                "lifecycle driver never started".into(),
            ));
        }
    }
}

pub(super) struct PendingDeployment {
    deployment: Option<Deployment>,
    ready: oneshot::Receiver<Result<()>>,
}

impl PendingDeployment {
    pub(super) async fn wait_ready(mut self) -> Result<Deployment> {
        (&mut self.ready).await.map_err(|_| {
            VertxError::DeploymentStartFailed("lifecycle driver terminated".into())
        })??;
        Ok(self
            .deployment
            .take()
            .expect("pending deployment owns its handle"))
    }
}

impl Drop for PendingDeployment {
    fn drop(&mut self) {
        if let Some(deployment) = &self.deployment {
            deployment.begin_stop();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::DeploymentName;
    use crate::{Result, Verticle, VertxError};
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn discarding_an_accepted_driver_before_first_poll_releases_its_registration() {
        let runtime = crate::VertxRuntime::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .build()
            .unwrap();
        let vertx = runtime.vertx();
        let mut outstanding = None;
        let pending = vertx
            .inner
            .submit_deployment(
                None,
                DeploymentName::new("test", None),
                |scope, submission| {
                    outstanding = Some(submission);
                    let ctx = crate::context::Context::new_worker(&vertx.inner, scope);
                    Ok(ctx.deployment().unwrap())
                },
            )
            .unwrap();
        assert_eq!(vertx.diagnostics_snapshot().active_deployments, 1);
        drop(outstanding);
        assert!(matches!(
            pending.wait_ready().await,
            Err(VertxError::DeploymentStartFailed(_))
        ));
        assert_eq!(vertx.diagnostics_snapshot().active_deployments, 0);
        runtime.close().await.unwrap();
    }

    #[rstest::rstest]
    #[case::error(false)]
    #[case::panic(true)]
    #[tokio::test]
    async fn close_waits_for_a_registered_submission_to_fail(#[case] panics: bool) {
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
            submitter
                .inner
                .submit_deployment(None, DeploymentName::new("test", None), |_, _| {
                    registered.send(()).unwrap();
                    release.recv().unwrap();
                    if panics {
                        panic!("executor rejected submission");
                    }
                    Err(VertxError::Other("executor rejected submission".into()))
                })
        });
        ready.await.unwrap();
        let closed = runtime.close();
        tokio::pin!(closed);
        assert!(futures::poll!(&mut closed).is_pending());
        assert_eq!(vertx.diagnostics_snapshot().active_deployments, 1);
        fail.send(()).unwrap();
        let failure = submission.join().unwrap().err().unwrap();
        assert!(matches!(
            (&failure, panics),
            (VertxError::Panic(_), true) | (VertxError::Other(_), false)
        ));
        assert!(
            matches!(closed.await, Err(VertxError::CleanupFailed(errors))
                if matches!(errors.as_slice(), [VertxError::DeploymentCleanupFailed {cause, ..}] if matches!(cause.as_ref(), VertxError::Other(error) | VertxError::Panic(error) if error == "executor rejected submission"))
            )
        );
        assert_eq!(vertx.diagnostics_snapshot().active_deployments, 0);
    }

    #[rstest::rstest]
    #[case::error(false)]
    #[case::panic(true)]
    #[tokio::test]
    async fn parent_stop_covers_child_registered_before_executor_submission(#[case] panics: bool) {
        struct Parent;
        impl Verticle for Parent {
            async fn start(&mut self, _ctx: &crate::EventLoopContext) -> Result<()> {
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
            submitter.inner.submit_deployment(
                Some(id),
                DeploymentName::new("test", None),
                |_, _| {
                    registered.send(()).unwrap();
                    release.recv().unwrap();
                    if panics {
                        panic!("child submission failed");
                    }
                    Err(VertxError::Other("child submission failed".into()))
                },
            )
        });
        ready.await.unwrap();
        let stopped = parent.stop();
        tokio::pin!(stopped);
        assert!(futures::poll!(&mut stopped).is_pending());
        fail.send(()).unwrap();
        let failure = submission.join().unwrap().err().unwrap();
        assert!(matches!(
            (&failure, panics),
            (VertxError::Panic(_), true) | (VertxError::Other(_), false)
        ));
        assert!(
            matches!(stopped.await, Err(VertxError::DeploymentCleanupFailed {cause, ..}) if matches!(cause.as_ref(), VertxError::Other(reason) | VertxError::Panic(reason) if reason == "child submission failed"))
        );
        assert_eq!(vertx.diagnostics_snapshot().active_deployments, 0);
        runtime.close().await.unwrap();
    }
}
