use super::support::report_on_thread_exit;
use rstest::rstest;
use std::future::pending;
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{
    Result, Verticle, VertxHandle, VertxRuntime, WorkerVerticle, diagnostics::ExecutionInfo,
    diagnostics::ExecutorThread, diagnostics::ThreadingModel, runtime::ShutdownOptions,
};

#[rstest]
#[case::event_loop(ThreadingModel::EventLoop)]
#[case::worker(ThreadingModel::Worker)]
#[tokio::test]
async fn runtime_drop_stops_deployments_and_tasks_holding_injected_handles(
    #[case] model: ThreadingModel,
) {
    struct Service {
        retained: Option<VertxHandle>,
        ready: Option<oneshot::Sender<VertxHandle>>,
        stopped: Option<oneshot::Sender<()>>,
        destroyed: Option<oneshot::Sender<()>>,
        exited: Option<oneshot::Sender<()>>,
    }
    impl Service {
        fn start_task(&mut self, vertx: &VertxHandle, deployment: crate::Deployment) -> Result<()> {
            self.retained = Some(vertx.clone());
            report_on_thread_exit(self.exited.take().unwrap());
            let ready = self.ready.take().unwrap();

            let instance = vertx.clone();
            deployment.context().unwrap().spawn(async move {
                ready.send(instance.clone()).ok();
                pending::<()>().await;
                assert!(instance.is_work_admission_closed());
                Ok(())
            })?;
            Ok(())
        }

        async fn cleanup(&mut self, vertx: &crate::StopContext) -> Result<()> {
            assert!(self.retained.as_ref().unwrap().is_work_admission_closed());
            let deployment = vertx.deployment_id();
            vertx
                .spawn_blocking(move || {
                    let execution = ExecutionInfo::current().unwrap();
                    assert_eq!(execution.deployment_id, Some(deployment));
                    assert_eq!(execution.executor_thread, ExecutorThread::Worker);
                })?
                .await?;
            self.stopped.take().unwrap().send(()).ok();
            Ok(())
        }
    }
    impl Verticle for Service {
        async fn start(&mut self, vertx: &vertx_rs::EventLoopContext) -> Result<()> {
            self.start_task(vertx.vertx_handle(), vertx.deployment().unwrap())
        }

        async fn stop(&mut self, vertx: &vertx_rs::StopContext) -> Result<()> {
            self.cleanup(vertx).await
        }
    }
    impl WorkerVerticle for Service {
        async fn start(&mut self, vertx: &vertx_rs::WorkerContext) -> Result<()> {
            self.start_task(vertx.vertx_handle(), vertx.deployment().unwrap())
        }

        async fn stop(&mut self, vertx: &vertx_rs::StopContext) -> Result<()> {
            self.cleanup(vertx).await
        }
    }
    impl Drop for Service {
        fn drop(&mut self) {
            self.destroyed.take().unwrap().send(()).ok();
        }
    }

    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .shutdown_options(ShutdownOptions {
            task_drain_timeout: Duration::from_millis(100),
        })
        .build()
        .unwrap();
    let owner = runtime.vertx_handle().clone();

    let (ready, started) = oneshot::channel();
    let (stopped, mut cleaned) = oneshot::channel();
    let (destroyed, mut drop_notice) = oneshot::channel();
    let (exited, mut thread_exit) = oneshot::channel();
    let service = Service {
        retained: None,
        ready: Some(ready),
        stopped: Some(stopped),
        destroyed: Some(destroyed),
        exited: Some(exited),
    };
    let deployment = match model {
        ThreadingModel::EventLoop => owner.deploy(service).await,
        ThreadingModel::Worker => owner.deploy_worker(service).await,
    }
    .unwrap();
    let timeout = Duration::from_secs(5);
    let observer = tokio::time::timeout(timeout, started)
        .await
        .unwrap()
        .unwrap();

    assert!(!observer.is_work_admission_closed());
    let closed = runtime.wait_closed();
    drop(runtime);
    assert!(observer.is_work_admission_closed());
    tokio::time::timeout(timeout, closed)
        .await
        .unwrap()
        .unwrap();
    deployment.wait_stopped().await.unwrap();
    cleaned.try_recv().unwrap();
    drop_notice.try_recv().unwrap();
    thread_exit.try_recv().unwrap();
}
