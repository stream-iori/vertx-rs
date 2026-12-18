use super::{Executors, VertxInner};
use crate::context::{Context, ThreadIdentity, thread_identity};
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
    fn lock_failures(&self) -> impl Iterator<Item = VertxError> {
        let components = [
            ("deployments", self.deployments.is_poisoned()),
            (
                "blocked_thread_checker",
                self.blocked_thread_checker.is_poisoned(),
            ),
            ("tcp_listeners", self.services.tcp.is_poisoned()),
            ("event_bus_routes", self.services.event_bus.is_poisoned()),
        ];
        components
            .into_iter()
            .filter_map(|(component, poisoned)| {
                poisoned.then_some(VertxError::LockPoisoned { component })
            })
            .chain(self.lifetime.scope.lock_failures())
    }

    pub(super) fn begin_close(
        self: &Arc<Self>,
        services: &[TcpServer],
        grace: Duration,
    ) -> Result<()> {
        let request = {
            let deployments = self.deployment_registry();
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
            let deployments: Vec<_> = self.deployment_registry().values().cloned().collect();
            for deployment in deployments {
                deployment.work.begin_stop();
                deployment.work.unregister_resources();
                deployment.work.abort_tasks();
            }
            self.executors.workers.begin_stop();
            self.executors.event_loops.begin_stop();
            let checker = self
                .blocked_thread_checker
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            drop(checker);
            let mut outcome = Err(error);
            for cleanup in self
                .services
                .exceptions
                .finish()
                .into_iter()
                .chain(self.lock_failures())
            {
                crate::error::retain_failure(&mut outcome, cleanup);
            }
            self.services.event_bus.finish_traces();
            self.close_result.send_replace(Some(outcome.clone()));
            return outcome;
        }
        Ok(())
    }

    fn close_after_drain(&self) -> Vec<Arc<DeploymentScope>> {
        let deployments = self.deployment_registry();
        self.lifetime.scope.close_instance_admission();
        roots(&deployments)
    }

    fn stop_work(&self, scopes: &[Arc<DeploymentScope>]) {
        self.services
            .diagnostics
            .close_stage(CloseStage::Deployments);
        self.services.tcp.close_admission();
        // Existing EventBus reservations observe this root cancellation.
        self.lifetime.scope.begin_stop();
        for scope in scopes {
            scope.work.begin_stop();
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
                if let Err(error) = scope.wait_for_cleanup().await {
                    errors.push(error);
                }
            }
            errors
        };
        let (deployment_errors, (), mut errors) = tokio::join!(
            wait_deployments,
            root.drain_tasks(self.lifetime.shutdown_options.task_drain_timeout()),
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
        errors.extend(self.lock_failures());
        self.services.event_bus.finish_traces();
        diagnostics.close_stage(CloseStage::EventLoopJoin);
        let checker = self
            .blocked_thread_checker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        self.executors
            .event_loops
            .finish_shutdown(errors, self.close_result.clone(), checker);
        Ok(())
    }

    pub(super) fn check_close_waiter(self: &Arc<Self>) -> Result<()> {
        // A discarded output can run its destructor after the logical Context
        // has been restored. Shutdown still has to join that physical Worker.
        let instance = self.services.diagnostics.instance;
        if self.executors.event_loops.owns_current_thread()
            || Context::with_current(|current| current.is_some_and(|ctx| ctx.belongs_to(self)))
            || matches!(thread_identity(),
                Some(ThreadIdentity::Worker(id) | ThreadIdentity::BlockedThreadChecker(id))
                    if id == instance
            )
        {
            return Err(VertxError::WouldDeadlock);
        }
        Ok(())
    }

    pub(super) async fn wait_closed(self: &Arc<Self>) -> Result<()> {
        wait_with_context_check(|| self.check_close_waiter(), async {
            wait_for_completion(self.close_result.subscribe(), || VertxError::VertxClosed).await
        })
        .await
    }
}

async fn shutdown_workers(
    executors: &Arc<Executors>,
    cleanup_pool: Result<WorkerPool>,
) -> Vec<VertxError> {
    executors.workers.begin_stop();
    let (joined, cleanup_errors) = match cleanup_pool {
        Ok(pool) => {
            let executors = executors.clone();
            let joined = async {
                let job = pool.spawn_blocking(move || Ok(executors.workers.join_threads()))?;
                job.await.map_err(|_| {
                    VertxError::JoinFailed("worker cleanup result channel closed".into())
                })?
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
    async fn poisoned_registry_allows_queries_and_finishes_shutdown_once() {
        let vertx = crate::Vertx::try_new().unwrap();
        struct Active;
        impl crate::Verticle for Active {
            async fn start(&mut self, _: &crate::EventLoopContext) -> crate::Result<()> {
                Ok(())
            }
        }
        let active = vertx.deploy(Active).await.unwrap();
        crate::error::poison(&vertx.inner.deployments);
        assert_eq!(vertx.deployments().len(), 1);
        assert_eq!(vertx.deployment(active.id()).unwrap().id(), active.id());
        assert!(matches!(
            vertx.deploy(Active).await,
            Err(VertxError::LockPoisoned {
                component: "deployments"
            })
        ));
        let (first, second) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(vertx.close(), vertx.wait_closed())
        })
        .await
        .unwrap();
        for result in [first, second, vertx.close().await] {
            assert!(matches!(result, Err(VertxError::CleanupFailed(errors)) if
                matches!(errors.as_slice(), [VertxError::LockPoisoned { component: "deployments" }])));
        }
        active.wait_stopped().await.unwrap();
        assert!(vertx.deployments().is_empty());
    }

    #[tokio::test]
    async fn cleanup_pool_start_failure_still_joins_workers() {
        thread_local! {
            static EXIT: RefCell<Option<oneshot::Sender<()>>> = const { RefCell::new(None) };
        }
        let vertx = crate::Vertx::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .build()
            .unwrap();
        let executors = &vertx.inner.executors;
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

        let error = VertxError::other("injected cleanup pool start failure");
        let errors = shutdown_workers(executors, Err(error)).await;
        assert!(
            matches!(&errors[..], [VertxError::Other(failure)] if failure.message == "injected cleanup pool start failure")
        );
        assert!(matches!(
            ended.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
        vertx.close().await.unwrap();
    }

    #[rstest::rstest]
    #[case::dispatch_failure(false)]
    #[case::dispatch_and_handler_cleanup_failure(true)]
    #[tokio::test]
    async fn begin_close_records_dispatch_failure_and_clears_routes(#[case] fail_cleanup: bool) {
        const ADDRESS: MessageAddress<()> = MessageAddress::new("close-dispatch-failure");
        let guard = std::mem::DropGuard::new(fail_cleanup, |fail| {
            assert!(!fail, "handler cleanup failed");
        });
        let vertx = crate::Vertx::builder()
            .exception_handler(move |_| {
                let _ = &guard;
            })
            .event_loop_threads(1)
            .worker_threads(1)
            .diagnostics(
                DiagnosticsOptions::default()
                    .with_blocked_thread_check_interval(Some(Duration::from_secs(60))),
            )
            .build()
            .unwrap();

        vertx
            .spawn(async move {
                crate::EventLoopContext::try_current()?
                    .vertx()
                    .event_bus()
                    .consumer(&ADDRESS)?
                    .register(|_| Ok(()))?;
                Ok::<_, VertxError>(())
            })
            .unwrap()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(vertx.diagnostics_snapshot().active_consumers, 1);

        let (done, mut event_loops_exited) = watch::channel(None);
        vertx
            .inner
            .executors
            .event_loops
            .finish_shutdown(Vec::new(), done, None);
        let failed = vertx.begin_close();
        assert!(vertx.is_work_admission_closed());
        assert!(vertx.inner.blocked_thread_checker.lock().unwrap().is_none());
        assert!(matches!(
            vertx.inner.executors.workers.spawn_blocking(|| Ok(())),
            Err(VertxError::VertxClosed)
        ));
        assert_eq!(vertx.diagnostics_snapshot().active_consumers, 0);
        assert_eq!(
            vertx.diagnostics_snapshot().close_stage,
            crate::CloseStage::Failed
        );

        let (first, second) = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(vertx.close(), vertx.wait_closed())
        })
        .await
        .unwrap();
        for result in [failed, first, second] {
            if fail_cleanup {
                assert!(
                    matches!(result, Err(VertxError::LifecycleFailed { cause, cleanup })
                        if matches!(*cause, VertxError::VertxClosed) &&
                        matches!(&cleanup[..], [VertxError::Panic(failure)] if failure.message == "handler cleanup failed")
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
        assert!(vertx.inner.executors.workers.shutdown().await.is_empty());
    }
}
