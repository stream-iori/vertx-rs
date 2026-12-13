use super::{Executors, Vertx, VertxInner, VertxRuntime};
use crate::context::{ThreadIdentity, thread_identity};
use crate::deployment::DeploymentScope;
use crate::diagnostics::CloseStage;
use crate::task::{wait_for_completion, wait_with_context_check};
use crate::worker_pool::WorkerPool;
use crate::{DeploymentId, Result, TaskId, TcpServer, VertxError};
use futures::future::join_all;
use std::collections::{HashMap, HashSet};
use std::future::{Future, ready};
use std::sync::Arc;
use std::time::{Duration, Instant};

impl VertxRuntime {
    /// Requests ordinary shutdown immediately. Repeated requests share the first outcome.
    pub fn request_close(&self) -> Result<()> {
        self.vertx.inner.request_close()
    }

    /// Requests shutdown immediately, draining the selected services before closing.
    pub fn request_close_with_drain(&self, services: &[TcpServer], grace: Duration) -> Result<()> {
        self.vertx.inner.request_shutdown(services, grace)
    }

    /// Starts ordinary shutdown on first poll, then waits for all threads to exit.
    pub fn close(&self) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        self.close_with_drain(&[], Duration::ZERO)
    }

    /// On first poll asks the selected services to drain, then closes the runtime.
    /// The first accepted request wins. Dropping a started wait leaves cleanup running.
    pub fn close_with_drain(
        &self,
        services: &[TcpServer],
        grace: Duration,
    ) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        let observer = self.vertx.clone();
        let services = services.to_vec();
        let closed = self.closed();
        async move {
            observer.check_close_waiter()?;
            observer.inner.request_shutdown(&services, grace)?;
            closed.await
        }
    }

    /// Waits for the final shutdown result, even if a request has yet to arrive.
    /// Success means the instance's executor and checker threads have been joined.
    /// Waiting in this instance's Context or on its EventLoop, Worker or checker threads
    /// returns [`VertxError::WouldDeadlock`].
    pub fn closed(&self) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        let observer = self.vertx.clone();
        async move {
            wait_with_context_check(
                || observer.check_close_waiter(),
                observer.inner.wait_closed(),
            )
            .await
        }
    }
}

impl Vertx {
    fn check_close_waiter(&self) -> Result<()> {
        // A discarded output can run its destructor after the logical Context
        // has been restored. Shutdown still has to join that physical Worker.
        let instance = self.inner.services.diagnostics.instance;
        if self.inner.executors.event_loops.owns_current_thread()
            || self.with_current_context(|current| current.is_some())
            || matches!(thread_identity(),
                Some(ThreadIdentity::Worker(id) | ThreadIdentity::BlockedThreadChecker(id))
                    if id == instance
            )
        {
            return Err(VertxError::WouldDeadlock);
        }
        Ok(())
    }
}

enum CloseRequest {
    Immediate(Vec<Arc<DeploymentScope>>),
    Drain(DrainRequest),
}

struct DrainRequest {
    services: Vec<TcpServer>,
    deadline: Instant,
    grace: Duration,
}

impl VertxInner {
    pub(super) fn request_close(self: &Arc<Self>) -> Result<()> {
        self.request_shutdown(&[], Duration::ZERO)
    }

    pub(super) fn request_shutdown(
        self: &Arc<Self>,
        services: &[TcpServer],
        grace: Duration,
    ) -> Result<()> {
        let request = {
            let deployments = self.deployments.lock().unwrap();
            let scope = &self.lifetime.scope;
            let admission = scope.instance_admission();
            if admission.ensure_open_for_ingress().is_err() {
                return Ok(());
            }

            if services
                .iter()
                .any(|service| service.instance_id() != self.services.diagnostics.instance)
            {
                return Err(VertxError::InvalidOptions(
                    "TCP service belongs to another Vertx instance".into(),
                ));
            }
            if services.is_empty() || grace.is_zero() {
                scope.close_instance_admission();
                CloseRequest::Immediate(roots(&deployments))
            } else {
                let deadline = Instant::now().checked_add(grace).ok_or_else(|| {
                    VertxError::InvalidOptions("instance drain deadline is out of range".into())
                })?;
                let mut seen = HashSet::new();
                let services = services
                    .iter()
                    .filter(|service| seen.insert(service.task_id()))
                    .cloned()
                    .collect();
                admission.begin_draining();
                CloseRequest::Drain(DrainRequest {
                    services,
                    deadline,
                    grace,
                })
            }
        };
        // Cancellation and tracing may call code that reenters Vertx.
        match &request {
            CloseRequest::Immediate(scopes) => self.stop_work(scopes),
            CloseRequest::Drain(drain) => {
                self.services.diagnostics.close_stage(CloseStage::Draining);
                for service in &drain.services {
                    service.request_instance_drain(drain.deadline, drain.grace);
                }
            }
        }

        let owner = self.clone();
        let loops = &self.executors.event_loops;
        let control_loop = loops.pick();
        if let Err(error) = loops.spawn_pinned(control_loop, TaskId::next(), move || async move {
            match request {
                CloseRequest::Immediate(scopes) => {
                    owner.finish_close(scopes, ready(Vec::new())).await
                }
                CloseRequest::Drain(drain) => owner.drain_then_close(drain).await,
            }
        }) {
            if !self.lifetime.scope.instance_admission_closed() {
                self.stop_work(&self.close_after_drain());
            }
            // No coordinator can drain this work. Stop the pools independently
            // of any Vertx handles retained by user code.
            self.services.event_bus.close();
            self.lifetime.scope.unregister_resources();
            self.lifetime.scope.abort_tasks();
            let deployments: Vec<_> = self.deployments.lock().unwrap().values().cloned().collect();
            for deployment in deployments {
                deployment.work.request_stop();
                deployment.work.unregister_resources();
                deployment.work.abort_tasks();
            }
            self.executors.workers.request_stop();
            self.executors.event_loops.request_stop();
            let checker = self.blocked_thread_checker.lock().unwrap().take();
            drop(checker);
            let mut outcome = Err(error);
            for cleanup in self.services.exceptions.finish() {
                crate::error::retain_failure(&mut outcome, cleanup);
            }
            self.services.event_bus.finish_traces();
            self.close_result.send_replace(Some(outcome.clone()));
            return outcome;
        }
        Ok(())
    }

    fn close_after_drain(&self) -> Vec<Arc<DeploymentScope>> {
        let deployments = self.deployments.lock().unwrap();
        self.lifetime.scope.close_instance_admission();
        roots(&deployments)
    }

    fn stop_work(&self, scopes: &[Arc<DeploymentScope>]) {
        self.services
            .diagnostics
            .close_stage(CloseStage::Deployments);
        self.services.tcp.close_admission();
        // Existing EventBus reservations observe this root cancellation.
        self.lifetime.scope.request_stop();
        for scope in scopes {
            scope.work.request_stop();
        }
    }

    async fn drain_then_close(self: Arc<Self>, drain: DrainRequest) -> Result<()> {
        let services = join_all(drain.services.iter().map(TcpServer::wait));
        tokio::pin!(services);
        let deadline = tokio::time::Instant::from_std(drain.deadline);
        let drained = tokio::time::timeout_at(deadline, services.as_mut()).await;
        if drained.is_err() {
            for service in &drain.services {
                service.force_at_deadline();
            }
        }
        let scopes = self.close_after_drain();
        self.stop_work(&scopes);

        let wait_services = async {
            let outcomes = match drained {
                Ok(outcomes) => outcomes,
                Err(_) => services.await,
            };
            outcomes.into_iter().filter_map(Result::err).collect()
        };
        self.finish_close(scopes, wait_services).await
    }

    async fn finish_close(
        self: Arc<Self>,
        scopes: Vec<Arc<DeploymentScope>>,
        wait_services: impl Future<Output = Vec<VertxError>>,
    ) -> Result<()> {
        self.services.event_bus.close();
        let root = &self.lifetime.scope;
        root.unregister_resources();
        let wait_deployments = async {
            let mut errors = Vec::new();
            for scope in scopes {
                if let Err(error) = scope.wait().await {
                    errors.push(error);
                }
            }
            errors
        };
        let (deployment_errors, (), mut errors) = tokio::join!(
            wait_deployments,
            root.drain_tasks(self.lifetime.shutdown_options.task_drain_grace),
            wait_services,
        );
        errors.extend(deployment_errors);

        let diagnostics = &self.services.diagnostics;
        diagnostics.close_stage(CloseStage::Blocking);
        root.wait_blocking().await;
        diagnostics.close_stage(CloseStage::WorkerJoin);
        let cleanup_pool =
            WorkerPool::with_thread_name(1, diagnostics.instance, "vertx-rs-cleanup");
        errors.extend(shutdown_workers(&self.executors, cleanup_pool).await);

        errors.extend(self.services.exceptions.finish());
        self.services.event_bus.finish_traces();
        diagnostics.close_stage(CloseStage::EventLoopJoin);
        let checker = self.blocked_thread_checker.lock().unwrap().take();
        self.executors
            .event_loops
            .finish_shutdown(errors, self.close_result.clone(), checker);
        Ok(())
    }

    async fn wait_closed(&self) -> Result<()> {
        wait_for_completion(self.close_result.subscribe(), || VertxError::VertxClosed).await
    }
}

async fn shutdown_workers(
    executors: &Arc<Executors>,
    cleanup_pool: Result<WorkerPool>,
) -> Vec<VertxError> {
    executors.workers.request_stop();
    let (joined, cleanup_errors) = match cleanup_pool {
        Ok(pool) => {
            let executors = executors.clone();
            let joined = async {
                let job = pool.spawn_blocking(move || Ok(executors.workers.join_threads()))?;
                job.await
                    .map_err(|_| VertxError::Join("worker cleanup result channel closed".into()))?
            }
            .await;
            (joined, pool.shutdown().await)
        }
        Err(error) => (Err(error), Vec::new()),
    };
    let mut errors = match joined {
        Ok(errors) => errors,
        Err(error) => {
            let mut errors = vec![error];
            errors.extend(executors.workers.shutdown().await);
            errors
        }
    };
    errors.extend(cleanup_errors);
    errors
}

fn roots(deployments: &HashMap<DeploymentId, Arc<DeploymentScope>>) -> Vec<Arc<DeploymentScope>> {
    deployments
        .values()
        .filter(|scope| scope.parent_id().is_none())
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::shutdown_workers;
    use crate::{DiagnosticsOptions, MessageAddress, VertxError};
    use std::cell::RefCell;
    use std::time::Duration;
    use tokio::sync::{oneshot, watch};

    #[tokio::test]
    async fn cleanup_pool_start_failure_still_joins_workers() {
        thread_local! {
            static EXIT: RefCell<Option<oneshot::Sender<()>>> = const { RefCell::new(None) };
        }
        let runtime = crate::VertxRuntime::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .build()
            .unwrap();
        let vx = runtime.vertx();
        let executors = &vx.inner.executors;
        let (exit, mut ended) = oneshot::channel();
        executors
            .workers
            .spawn_blocking(move || {
                EXIT.with(|slot| *slot.borrow_mut() = Some(exit));
                Ok(())
            })
            .unwrap()
            .await
            .unwrap()
            .unwrap();

        let error = VertxError::Other("injected cleanup pool start failure".into());
        let errors = shutdown_workers(executors, Err(error)).await;
        assert!(
            matches!(&errors[..], [VertxError::Other(message)] if message == "injected cleanup pool start failure")
        );
        assert!(matches!(
            ended.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
        runtime.close().await.unwrap();
    }

    #[rstest::rstest]
    #[case::dispatch_failure(false)]
    #[case::dispatch_and_handler_cleanup_failure(true)]
    #[tokio::test]
    async fn request_close_records_dispatch_failure_and_clears_routes(#[case] fail_cleanup: bool) {
        const ADDRESS: MessageAddress<()> = MessageAddress::new("close-dispatch-failure");
        let guard = std::mem::DropGuard::new(fail_cleanup, |fail| {
            assert!(!fail, "handler cleanup failed");
        });
        let runtime = crate::VertxRuntime::builder()
            .exception_handler(move |_| {
                let _ = &guard;
            })
            .event_loop_threads(1)
            .worker_threads(1)
            .diagnostics(DiagnosticsOptions {
                blocked_thread_check_interval: Some(Duration::from_secs(60)),
                ..Default::default()
            })
            .build()
            .unwrap();
        let vx = runtime.vertx();

        vx.spawn(async move {
            crate::LocalContext::try_current()?
                .consumer(&ADDRESS)?
                .handler(|_| Ok(()))?;
            Ok::<_, VertxError>(())
        })
        .unwrap()
        .await
        .unwrap()
        .unwrap();
        assert_eq!(vx.diagnostics().active_consumers, 1);

        let (done, mut event_loops_exited) = watch::channel(None);
        vx.inner
            .executors
            .event_loops
            .finish_shutdown(Vec::new(), done, None);
        let failed = runtime.request_close();
        assert!(vx.is_admission_closed());
        assert!(vx.inner.blocked_thread_checker.lock().unwrap().is_none());
        assert!(matches!(
            vx.inner.executors.workers.spawn_blocking(|| Ok(())),
            Err(VertxError::VertxClosed)
        ));
        assert_eq!(vx.diagnostics().active_consumers, 0);
        assert_eq!(vx.diagnostics().close_stage, crate::CloseStage::Failed);

        let (first, second) = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(runtime.close(), runtime.closed())
        })
        .await
        .unwrap();
        for result in [failed, first, second] {
            if fail_cleanup {
                assert!(
                    matches!(result, Err(VertxError::LifecycleFailed { cause, cleanup })
                        if matches!(*cause, VertxError::VertxClosed) &&
                        matches!(&cleanup[..], [VertxError::Panic(message)] if message == "handler cleanup failed")
                    )
                );
            } else {
                assert!(matches!(result, Err(VertxError::VertxClosed)));
            }
        }

        assert!(matches!(
            event_loops_exited
                .wait_for(Option::is_some)
                .await
                .unwrap()
                .as_ref(),
            Some(Ok(()))
        ));
        assert!(vx.inner.executors.workers.shutdown().await.is_empty());
    }
}
