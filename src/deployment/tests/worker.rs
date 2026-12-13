//! Native Worker scheduling, parallelism, migration and destructor ownership.

use super::WorkerDropProbe;
use super::support::{capture_worker, worker};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{
    Result, VertxError, VertxRuntime, diagnostics::ExecutionInfo, diagnostics::ExecutorThread,
};

#[tokio::test]
async fn worker_context_serializes_all_ordinary_executions() {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(4)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let active = Arc::new(AtomicUsize::new(0));
    let maximum = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = oneshot::channel();
    let (a, m) = (active.clone(), maximum.clone());
    vertx
        .deploy_worker(worker(move |ctx| async move {
            let id = ExecutionInfo::current().unwrap().deployment_id;
            let deployment = ctx.deployment().unwrap();
            let mut handles = Vec::new();
            for _ in 0..32 {
                let (a, m) = (a.clone(), m.clone());
                handles.push(deployment.context().unwrap().spawn(async move {
                    for _ in 0..5 {
                        let n = a.fetch_add(1, Ordering::SeqCst) + 1;
                        m.fetch_max(n, Ordering::SeqCst);
                        assert_eq!(ExecutionInfo::current().unwrap().deployment_id, id);
                        std::thread::sleep(Duration::from_micros(100));
                        a.fetch_sub(1, Ordering::SeqCst);
                        tokio::task::yield_now().await;
                    }
                    Ok(())
                })?);
            }
            deployment.context().unwrap().spawn(async move {
                for handle in handles {
                    handle.await?;
                }
                tx.send(()).ok();
                Ok(())
            })?;
            Ok(())
        }))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), rx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(maximum.load(Ordering::SeqCst), 1);
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn single_worker_reuses_thread_while_future_waits_and_can_await_blocking() {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let (ctx, _) = capture_worker(vertx).await;
    let (entered, started) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let id = Some(ctx.id());
    let first = ctx
        .context()
        .unwrap()
        .spawn(async move {
            entered.send(std::thread::current().id()).ok();
            wait.await.unwrap();
            assert_eq!(ExecutionInfo::current().unwrap().deployment_id, id);
            Ok(())
        })
        .unwrap();
    let thread = started.await.unwrap();
    let second = ctx
        .context()
        .unwrap()
        .spawn(async move {
            assert_eq!(std::thread::current().id(), thread);
            assert_eq!(
                tokio::runtime::Handle::current().runtime_flavor(),
                tokio::runtime::RuntimeFlavor::CurrentThread
            );
            let result = crate::WorkerContext::try_current()?
                .spawn_blocking(move || {
                    assert_eq!(std::thread::current().id(), thread);
                    assert!(matches!(
                        ExecutionInfo::current().map(|info| info.executor_thread),
                        Some(ExecutorThread::Worker)
                    ));
                    assert_eq!(ExecutionInfo::current().unwrap().deployment_id, id);
                    42
                })?
                .await?;
            assert_eq!(result, 42);
            assert_eq!(ExecutionInfo::current().unwrap().deployment_id, id);
            release.send(()).ok();
            Ok(())
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        first.await?;
        second.await
    })
    .await
    .unwrap()
    .unwrap();
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn worker_abort_before_first_poll_drops_on_owner_and_finishes_after_drop() {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let (ctx, _) = capture_worker(vertx).await;
    let (entered, started) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let blocker = vertx
        .spawn_blocking(move || {
            entered.send(()).ok();
            wait.recv().unwrap();
        })
        .unwrap();

    started.await.unwrap();
    let dropped = Arc::new(AtomicUsize::new(0));
    let probe = WorkerDropProbe {
        id: ctx.id(),
        dropped: dropped.clone(),
        panic: false,
    };
    let task = ctx
        .context()
        .unwrap()
        .spawn(async move {
            let _probe = probe;
            panic!("cancelled future was polled");
            #[allow(unreachable_code)]
            Ok(())
        })
        .unwrap();
    task.abort();
    assert!(!task.is_finished());
    release.send(()).unwrap();
    assert!(matches!(task.await, Err(VertxError::TaskCancelled)));
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    blocker.await.unwrap();
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn worker_destructor_panic_does_not_kill_thread_or_leak_context() {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let (ctx, _) = capture_worker(vertx).await;
    let dropped = Arc::new(AtomicUsize::new(0));
    let probe = WorkerDropProbe {
        id: ctx.id(),
        dropped: dropped.clone(),
        panic: true,
    };
    let (entered, started) = oneshot::channel();
    let task = ctx
        .context()
        .unwrap()
        .spawn(async move {
            let _probe = probe;
            entered.send(()).ok();
            std::future::pending::<Result<()>>().await
        })
        .unwrap();
    started.await.unwrap();
    task.abort();
    assert!(matches!(task.await, Err(VertxError::Panic(_))));
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    ctx.context()
        .unwrap()
        .spawn(async {
            assert!(ExecutionInfo::current().is_some());
            Ok(())
        })
        .unwrap()
        .await
        .unwrap();
    assert!(ExecutionInfo::current().is_none());
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn future_combinations_preserve_worker_context_and_keep_spawned_tasks_independent() {
    use futures::{FutureExt, future};
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let (ctx, _) = capture_worker(vertx).await;
    let owner = ctx.clone();
    ctx.context()
        .unwrap()
        .spawn(async move {
            let id = ExecutionInfo::current().unwrap().deployment_id;
            let futures = (0..3u8).map(|n| async move {
                tokio::task::yield_now().await;
                assert_eq!(ExecutionInfo::current().unwrap().deployment_id, id);
                Ok::<_, VertxError>(n)
            });
            assert_eq!(future::try_join_all(futures).await?, vec![0, 1, 2]);
            let outcomes = future::join_all(vec![
                future::ready(Ok::<_, VertxError>(1)),
                future::ready(Err(VertxError::Other("expected".into()))),
            ])
            .await;
            assert!(outcomes[0].is_ok());
            assert!(outcomes[1].is_err());
            let (value, remaining) = future::select_ok(vec![
                future::ready(Err::<u8, _>(VertxError::Other("first failed".into()))).boxed(),
                async move {
                    tokio::task::yield_now().await;
                    assert_eq!(ExecutionInfo::current().unwrap().deployment_id, id);
                    Ok(42u8)
                }
                .boxed(),
            ])
            .await?;
            assert_eq!(value, 42);
            drop(remaining);
            assert!(
                future::select_ok(vec![future::ready(Err::<u8, _>(VertxError::Other(
                    "all failed".into()
                )))])
                .await
                .is_err()
            );

            // Fail-fast drops a handle, but the submitted task remains managed.
            let (entered, started) = oneshot::channel();
            let (release, wait) = oneshot::channel();
            let (done, finished) = oneshot::channel();
            let child = owner.context().unwrap().spawn(async move {
                entered.send(()).ok();
                wait.await.unwrap();
                done.send(()).ok();
                Ok(())
            })?;
            started.await.unwrap();
            let result = future::try_join(
                future::ready(Err::<(), _>(VertxError::Other("fail fast".into()))),
                child,
            )
            .await;
            assert!(result.is_err());
            release.send(()).ok();
            finished.await.unwrap();
            assert_eq!(ExecutionInfo::current().unwrap().deployment_id, id);
            Ok(())
        })
        .unwrap()
        .await
        .unwrap();
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn worker_cancellation_destructor_serializes_with_ordinary_polls() {
    struct DropGate {
        entered: Option<oneshot::Sender<()>>,
        release: std::sync::mpsc::Receiver<()>,
        active: Arc<AtomicUsize>,
        id: vertx_rs::deployment::DeploymentId,
    }
    impl Drop for DropGate {
        fn drop(&mut self) {
            assert_eq!(
                ExecutionInfo::current().unwrap().deployment_id,
                Some(self.id)
            );
            self.active.store(1, Ordering::SeqCst);
            self.entered.take().unwrap().send(()).ok();
            self.release.recv().unwrap();
            self.active.store(0, Ordering::SeqCst);
        }
    }
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let (ctx, _) = capture_worker(vertx).await;
    let (other, _) = capture_worker(vertx).await;
    let active = Arc::new(AtomicUsize::new(0));
    let (entered, dropping) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let gate = DropGate {
        entered: Some(entered),
        release: wait,
        active: active.clone(),
        id: ctx.id(),
    };
    let (entered, running) = oneshot::channel();
    let task = ctx
        .context()
        .unwrap()
        .spawn(async move {
            let _gate = gate;
            entered.send(()).ok();
            std::future::pending::<Result<()>>().await
        })
        .unwrap();
    running.await.unwrap();
    task.abort();
    dropping.await.unwrap();
    let same = active.clone();
    let peer = ctx
        .context()
        .unwrap()
        .spawn(async move {
            assert_eq!(same.load(Ordering::SeqCst), 0);
            Ok(())
        })
        .unwrap();
    let independent = other
        .context()
        .unwrap()
        .spawn(async move {
            assert_eq!(active.load(Ordering::SeqCst), 1);
            Ok(())
        })
        .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(2), independent).await;
    release.send(()).unwrap();
    result.unwrap().unwrap();
    assert!(matches!(task.await, Err(VertxError::TaskCancelled)));
    peer.await.unwrap();
    runtime.close().await.unwrap();
}
