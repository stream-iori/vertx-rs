use super::{Vertx, VertxInner};
use crate::deployment::DeploymentScope;
use crate::diagnostics::CloseStage;
use crate::{DeploymentId, Result, TaskId, TcpServer, VertxError};
use futures::future::join_all;
use std::collections::{HashMap, HashSet};
use std::future::{Future, ready};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

impl Vertx {
    /// Requests ordinary instance shutdown without waiting.
    /// This can be called from an EventLoop or Worker of the instance.
    /// If an earlier request chose a drain, this call shares that shutdown.
    /// Use [`Self::wait_closed`]
    /// to observe the final result. The first call returns an error if it
    /// cannot schedule the shutdown task.
    pub fn request_close(&self) -> Result<()> {
        self.inner.request_close()
    }

    /// Stops accepting on the selected TCP services, then closes the instance.
    /// All services must belong to this instance. Duplicate handles count once.
    /// An empty list or zero grace requests ordinary shutdown. Invalid arguments
    /// leave admission open. The first accepted shutdown request wins.
    ///
    /// During drain, existing connections can still use the EventBus and Worker
    /// pool. New deployments and listeners return [`VertxError::VertxDraining`].
    /// The common deadline requests abort of unfinished connections. Their cleanup,
    /// any drain errors, and thread joins are observable with [`Self::wait_closed`].
    pub fn request_shutdown(&self, services: &[TcpServer], grace: Duration) -> Result<()> {
        self.inner.request_shutdown(services, grace)
    }

    /// Requests shutdown, or waits for an earlier request to run its course,
    /// up to the configured shutdown wait timeout.
    /// After a timeout or cancellation of this waiter, cleanup continues.
    /// Use [`Self::wait_closed`] to observe the final result.
    ///
    /// Success means all Worker and EventLoop threads have exited and been joined.
    /// Calling this from the instance's Context or EventLoop threads returns
    /// [`VertxError::WouldDeadlock`] before requesting shutdown.
    pub async fn close(&self) -> Result<()> {
        self.check_close_waiter()?;
        self.request_close()?;
        let wait_timeout = self.inner.lifetime.shutdown_options.wait_timeout;
        tokio::time::timeout(wait_timeout, self.inner.wait_closed())
            .await
            .map_err(|_| VertxError::ShutdownTimeout(wait_timeout))?
    }

    /// Waits for the final shutdown result, even if a request has yet to arrive.
    /// Success means all Worker and EventLoop threads have exited and been joined.
    /// Waiting in this instance's Context or on any of its EventLoop threads
    /// returns [`VertxError::WouldDeadlock`], including from raw Tokio tasks.
    pub async fn wait_closed(&self) -> Result<()> {
        self.check_close_waiter()?;
        self.inner.wait_closed().await
    }

    fn check_close_waiter(&self) -> Result<()> {
        if self.inner.executors.event_loops.owns_current_thread()
            || self.with_current_context(|current| current.is_some())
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

            let deadline =
                Instant::from_std(std::time::Instant::now().checked_add(grace).ok_or_else(
                    || VertxError::InvalidOptions("instance drain deadline is out of range".into()),
                )?);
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
            self.close_result.send_replace(Some(Err(error.clone())));
            return Err(error);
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
        let drained = tokio::time::timeout_at(drain.deadline, services.as_mut()).await;
        if drained.is_err() {
            for service in &drain.services {
                service.force_if_open();
            }
        }
        let scopes = self.close_after_drain();
        self.stop_work(&scopes);

        let wait_services = async {
            let mut errors = Vec::new();
            let outcomes = match drained {
                Ok(outcomes) => outcomes,
                Err(_) => {
                    errors.push(VertxError::ShutdownTimeout(drain.grace));
                    services.await
                }
            };
            errors.extend(outcomes.into_iter().filter_map(Result::err));
            errors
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
        if let Err(error) = self.services.exception_handler.seal() {
            errors.push(error);
        }
        diagnostics.close_stage(CloseStage::WorkerJoin);
        errors.extend(self.executors.workers.shutdown().await);

        diagnostics.close_stage(CloseStage::EventLoopJoin);
        self.executors
            .event_loops
            .finish_shutdown(errors, self.close_result.clone());
        Ok(())
    }

    async fn wait_closed(&self) -> Result<()> {
        let mut result = self.close_result.subscribe();
        loop {
            if let Some(outcome) = result.borrow().clone() {
                return outcome;
            }
            result
                .changed()
                .await
                .map_err(|_| VertxError::VertxClosed)?;
        }
    }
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
    use crate::{Vertx, VertxError};
    use std::time::Duration;
    use tokio::sync::watch;

    #[tokio::test]
    async fn request_close_records_dispatch_failure_and_clears_routes() {
        let vx = Vertx::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .build()
            .unwrap();
        let bus = vx.event_bus().unwrap();
        let _consumer = bus.consumer::<()>("close-dispatch-failure").unwrap();
        assert_eq!(vx.diagnostics().active_consumers, 1);

        let (done, mut event_loops_exited) = watch::channel(None);
        vx.inner
            .executors
            .event_loops
            .finish_shutdown(Vec::new(), done);
        assert!(matches!(vx.request_close(), Err(VertxError::VertxClosed)));
        assert!(vx.is_admission_closed());
        assert!(matches!(
            vx.inner.executors.workers.spawn_blocking(|| Ok(())),
            Err(VertxError::VertxClosed)
        ));
        assert_eq!(vx.diagnostics().active_consumers, 0);
        assert_eq!(vx.diagnostics().close_stage, "failed");

        vx.request_close().unwrap();
        let (first, second) = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(vx.wait_closed(), vx.wait_closed())
        })
        .await
        .unwrap();
        assert!(matches!(first, Err(VertxError::VertxClosed)));
        assert!(matches!(second, Err(VertxError::VertxClosed)));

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
