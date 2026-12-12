//! Shared fixed pool, ordered admission and non-preemptible work.

use super::support::{in_test_subprocess, local, runtime};
use rstest::rstest;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{
    ExecutionInfo, ExecutorThread, Result, ShutdownOptions, ThreadingModel, VertxError,
    VertxRuntime,
};

#[tokio::test]
async fn ordered_blocking_reentry_rejects_waiting_for_its_own_fifo_slot() {
    if !in_test_subprocess(
        "blocking::ordered_blocking_reentry_rejects_waiting_for_its_own_fifo_slot",
    ) {
        return;
    }
    let runtime = runtime();
    let vertx = runtime.vertx();
    let instance = vertx.clone();
    let result: Result<()> = vertx
        .execute_blocking(move || {
            futures::executor::block_on(instance.execute_blocking(|| panic!("nested job ran")))
        })
        .await;
    assert!(matches!(result, Err(VertxError::WouldDeadlock)));
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn sole_worker_rejects_blocking_reentry_on_first_poll() {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    for ordered_outer in [true, false] {
        let instance = vertx.clone();
        // A separately created future also targets the occupied pool.
        let ordered = vertx.execute_blocking(|| Ok(()));
        let probe = move || {
            futures::executor::block_on(async move {
                let unordered = instance.execute_blocking_with(|| Ok(()), false);
                tokio::pin!(ordered, unordered);
                assert!(matches!(
                    futures::poll!(&mut ordered),
                    Poll::Ready(Err(VertxError::WouldDeadlock))
                ));
                assert!(matches!(
                    futures::poll!(&mut unordered),
                    Poll::Ready(Err(VertxError::WouldDeadlock))
                ));
                Ok(())
            })
        };
        vertx
            .execute_blocking_with(probe, ordered_outer)
            .await
            .unwrap();
    }
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn ordered_blocking_created_in_a_closure_can_be_polled_later(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    let vertx = vx.clone();
    let (context_id, deferred) = vx
        .execute_blocking(move || {
            let context_id = ExecutionInfo::current().unwrap().context_id;
            let deferred =
                vertx.execute_blocking(|| Ok(ExecutionInfo::current().unwrap().context_id));
            Ok((context_id, deferred))
        })
        .await
        .unwrap();
    assert_eq!(deferred.await.unwrap(), context_id);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn execute_blocking_from_event_loop_verticle(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    vx.deploy(local(|vertx| async move {
        let thread = std::thread::current().id();
        let id = ExecutionInfo::current().unwrap().deployment_id;
        let result = vertx
            .execute_blocking(move || {
                assert_eq!(ExecutionInfo::current().unwrap().deployment_id, id);
                assert_eq!(
                    ExecutionInfo::current().unwrap().threading_model,
                    ThreadingModel::EventLoop
                );
                assert!(matches!(
                    ExecutionInfo::current().map(|info| info.thread),
                    Some(ExecutorThread::Worker)
                ));
                Ok(42)
            })
            .await?;
        assert_eq!(result, 42);
        assert_eq!(std::thread::current().id(), thread);
        assert_eq!(ExecutionInfo::current().unwrap().deployment_id, id);
        Ok(())
    }))
    .await
    .unwrap();
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn execute_blocking_after_undeploy_returns_terminated(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    let (deployment, blocking) = super::support::start_local(vx, |vertx| async move {
        Ok(vertx.execute_blocking(|| -> Result<()> { panic!("stopped work ran") }))
    })
    .await;
    deployment.stop().await.unwrap();
    assert!(matches!(
        blocking.await,
        Err(VertxError::DeploymentTerminated(id)) if id == deployment.id()
    ));
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn execute_blocking_is_fifo_by_default(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    let order = Arc::new(Mutex::new(Vec::new()));
    let o = order.clone();
    vx.deploy(local(move |vertx| async move {
        let (a, b, c) = (o.clone(), o.clone(), o.clone());
        let (x, y, z) = tokio::join!(
            vertx.execute_blocking(move || {
                a.lock().unwrap().push(0);
                std::thread::sleep(Duration::from_millis(5));
                Ok(())
            }),
            vertx.execute_blocking(move || {
                b.lock().unwrap().push(1);
                Ok(())
            }),
            vertx.execute_blocking(move || {
                c.lock().unwrap().push(2);
                Ok(())
            })
        );
        x?;
        y?;
        z?;
        Ok(())
    }))
    .await
    .unwrap();
    assert_eq!(*order.lock().unwrap(), vec![0, 1, 2]);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn unordered_blocking_obeys_configured_limit_and_can_overlap(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    let active = Arc::new(AtomicUsize::new(0));
    let maximum = Arc::new(AtomicUsize::new(0));
    let m = maximum.clone();
    vx.deploy(local(move |vertx| async move {
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let jobs = (0..8).map(|_| {
            let (a, m, b) = (active.clone(), m.clone(), barrier.clone());
            let vertx = &vertx;
            async move {
                let id = ExecutionInfo::current().unwrap().context_id;
                let operation = move || {
                    assert_eq!(ExecutionInfo::current().unwrap().context_id, id);
                    assert!(matches!(
                        ExecutionInfo::current().map(|info| info.thread),
                        Some(ExecutorThread::Worker)
                    ));
                    let n = a.fetch_add(1, Ordering::SeqCst) + 1;
                    m.fetch_max(n, Ordering::SeqCst);
                    b.wait();
                    a.fetch_sub(1, Ordering::SeqCst);
                    Ok(())
                };
                vertx.execute_blocking_with(operation, false).await
            }
        });
        for r in futures::future::join_all(jobs).await {
            r?;
        }
        Ok(())
    }))
    .await
    .unwrap();
    assert_eq!(maximum.load(Ordering::SeqCst), 2);
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn started_blocking_task_is_not_reported_as_aborted() {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .shutdown_options(ShutdownOptions {
            task_drain_grace: Duration::from_millis(20),
        })
        .build()
        .unwrap();
    let vx = runtime.vertx();
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let id = vx
        .deploy(local(move |vertx| async move {
            let instance = vertx.clone();
            vertx.spawn_local(async move {
                instance
                    .execute_blocking(move || {
                        started_tx.send(()).ok();
                        release_rx.recv().unwrap();
                        Ok(())
                    })
                    .await?;
                Ok(())
            })?;
            Ok(())
        }))
        .await
        .unwrap();
    started_rx.await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(40), id.stop())
            .await
            .is_err()
    );
    release_tx.send(()).unwrap();
    runtime.close().await.unwrap();
}

#[rstest]
#[case::stop(false)]
#[case::close(true)]
#[tokio::test]
async fn retained_fifo_waiter_does_not_delay_cleanup(runtime: VertxRuntime, #[case] close: bool) {
    use std::{future::Future, pin::Pin};
    use vertx_rs::{Verticle, Vertx};
    type Job = Pin<Box<dyn Future<Output = Result<()>> + Send>>;
    struct Ordered(Option<oneshot::Sender<Job>>);

    impl Verticle for Ordered {
        async fn start(&mut self, v: &Vertx) -> Result<()> {
            let (release, go) = std::sync::mpsc::channel();
            let (entered, wait) = oneshot::channel();
            let mut first = Box::pin(v.execute_blocking(move || {
                entered.send(()).unwrap();
                go.recv_timeout(Duration::from_secs(5)).unwrap();
                Ok(())
            }));
            tokio::select! { biased;
               res = &mut first => panic!("first finished early {res:?}"),
               res = wait => res.unwrap(),
            }
            // 第二项只轮询一次，此时第一项还持有顺序锁。
            let mut second: Job = Box::pin(v.execute_blocking(|| panic!("unsubmitted job ran")));
            assert!(futures::poll!(&mut second).is_pending());
            release.send(()).unwrap();
            first.await?;
            self.0.take().unwrap().send(second).ok().unwrap();
            Ok(())
        }

        async fn stop(&mut self, v: &Vertx) -> Result<()> {
            v.execute_blocking(|| Ok(())).await
        }
    }
    let v = runtime.vertx();
    let (tx, rx) = oneshot::channel();
    let group = v.deploy(Ordered(Some(tx))).await.unwrap();
    let waiting = rx.await.unwrap();
    let before = v.diagnostics();
    assert_eq!(before.blocking_running, 0);
    assert_eq!(before.blocking_waiting, 1);
    tokio::time::timeout(Duration::from_secs(3), async {
        if !close {
            group.stop().await.unwrap();
        }
        runtime.close().await.unwrap();
        group.stopped().await.unwrap();
    })
    .await
    .expect("a caller-held FIFO waiter blocked shutdown");
    let after = v.diagnostics();
    assert_eq!(after.blocking_waiting, 0);
    assert_eq!(after.active_tasks, 0);
    assert!(matches!(
        waiting.await,
        Err(VertxError::DeploymentTerminated(_))
    ));
}
