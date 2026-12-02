use super::support::report_on_thread_exit;
use rstest::rstest;
use std::future::pending;
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{
    ExecutionInfo, ExecutorThread, Result, ShutdownOptions, ThreadingModel, Verticle, Vertx,
    WorkerVerticle,
};

#[rstest]
#[case::event_loop(ThreadingModel::EventLoop)]
#[case::worker(ThreadingModel::Worker)]
#[tokio::test]
async fn last_owner_drop_stops_deployments_and_tasks_holding_injected_handles(
    #[case] model: ThreadingModel,
) {
    struct Service {
        retained: Option<Vertx>,
        ready: Option<oneshot::Sender<Vertx>>,
        stopped: Option<oneshot::Sender<()>>,
        destroyed: Option<oneshot::Sender<()>>,
        exited: Option<oneshot::Sender<()>>,
    }
    impl Service {
        fn start_task(&mut self, vertx: &Vertx) -> Result<()> {
            self.retained = Some(vertx.clone());
            report_on_thread_exit(self.exited.take().unwrap());
            let ready = self.ready.take().unwrap();
            let deployment = vertx.current_deployment().unwrap();
            let instance = vertx.clone();
            deployment.context().unwrap().spawn(async move {
                ready.send(instance.clone()).ok();
                pending::<()>().await;
                assert!(instance.is_admission_closed());
                Ok(())
            })?;
            Ok(())
        }

        async fn cleanup(&mut self, vertx: &Vertx) -> Result<()> {
            assert!(self.retained.as_ref().unwrap().is_admission_closed());
            let deployment = vertx.current_deployment().unwrap().id();
            vertx
                .execute_blocking(move || {
                    let execution = ExecutionInfo::current().unwrap();
                    assert_eq!(execution.deployment_id, Some(deployment));
                    assert_eq!(execution.thread, ExecutorThread::Worker);
                    Ok(())
                })
                .await?;
            self.stopped.take().unwrap().send(()).ok();
            Ok(())
        }
    }
    impl Verticle for Service {
        async fn start(&mut self, vertx: &Vertx) -> Result<()> {
            self.start_task(vertx)
        }

        async fn stop(&mut self, vertx: &Vertx) -> Result<()> {
            self.cleanup(vertx).await
        }
    }
    impl WorkerVerticle for Service {
        async fn start(&mut self, vertx: &Vertx) -> Result<()> {
            self.start_task(vertx)
        }

        async fn stop(&mut self, vertx: &Vertx) -> Result<()> {
            self.cleanup(vertx).await
        }
    }
    impl Drop for Service {
        fn drop(&mut self) {
            self.destroyed.take().unwrap().send(()).ok();
        }
    }

    let owner = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .shutdown_options(ShutdownOptions {
            task_drain_grace: Duration::from_millis(100),
        })
        .build()
        .unwrap();
    let last_owner = owner.clone();
    let (ready, started) = oneshot::channel();
    let (stopped, mut cleaned) = oneshot::channel();
    let (destroyed, mut drop_notice) = oneshot::channel();
    let (exited, mut thread_exit) = oneshot::channel();
    let factory = move || Service {
        retained: None,
        ready: Some(ready),
        stopped: Some(stopped),
        destroyed: Some(destroyed),
        exited: Some(exited),
    };
    let deployment = match model {
        ThreadingModel::EventLoop => owner.deploy(factory).await,
        ThreadingModel::Worker => owner.deploy_worker(factory).await,
    }
    .unwrap();
    let timeout = Duration::from_secs(5);
    let observer = tokio::time::timeout(timeout, started)
        .await
        .unwrap()
        .unwrap();
    drop(owner);
    assert!(!observer.is_admission_closed());
    let closed = last_owner.closed();
    drop(last_owner);
    assert!(observer.is_admission_closed());
    tokio::time::timeout(timeout, closed)
        .await
        .unwrap()
        .unwrap();
    deployment.stopped().await.unwrap();
    cleaned.try_recv().unwrap();
    drop_notice.try_recv().unwrap();
    thread_exit.try_recv().unwrap();
}
