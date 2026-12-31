//! Logical context isolation, physical thread affinity and managed dispatch.

use super::support::{call_on_context, capture, vertx};
use rstest::rstest;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::oneshot;
use vertx_rs::diagnostics::{ExecutionInfo, ExecutorThread};
use vertx_rs::{Result, Vertx, VertxError};

#[rstest]
#[tokio::test]
async fn raw_tokio_task_can_dispatch_to_its_own_event_loop(vertx: Vertx) {
    let (ctx, execution) = capture(&vertx).await;
    let target = ctx.clone();
    let task_vertx = vertx.clone();
    ctx.context()
        .unwrap()
        .spawn(async move {
            let thread = std::thread::current().id();
            let id = execution.context_id;
            tokio::spawn(async move {
                assert!(ExecutionInfo::current().is_none());
                assert!(crate::EventLoopContext::try_current().is_err());

                assert_eq!(std::thread::current().id(), thread);
                target
                    .context()
                    .unwrap()
                    .spawn(async move {
                        assert_eq!(ExecutionInfo::current().unwrap().context_id, id);
                        assert_eq!(std::thread::current().id(), thread);
                        Ok(())
                    })?
                    .await?;
                call_on_context(&task_vertx, move |ctx| {
                    assert!(ctx.deployment().is_none());
                    let execution = ExecutionInfo::current().unwrap();
                    assert!(matches!(
                        execution.executor_thread,
                        ExecutorThread::EventLoop(_)
                    ));
                    assert_ne!(execution.context_id, id);
                    Ok(())
                })
                .await?;
                assert!(ExecutionInfo::current().is_none());
                Ok(())
            })
            .await
            .unwrap()
        })
        .unwrap()
        .await
        .unwrap();
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn same_eventloop_send_spawn_switches_context_without_running_inline() {
    let vertx = Vertx::builder().event_loop_threads(1).build().unwrap();
    let (first, _) = capture(&vertx).await;
    let (second, _) = capture(&vertx).await;
    let first_id = Some(first.id());
    let second_id = Some(second.id());
    let ran = Arc::new(AtomicUsize::new(0));
    let observed = ran.clone();
    first
        .context()
        .unwrap()
        .spawn(async move {
            let thread = std::thread::current().id();
            assert_eq!(ExecutionInfo::current().unwrap().deployment_id, first_id);
            let task = second.context().unwrap().spawn(async move {
                assert_eq!(std::thread::current().id(), thread);
                assert_eq!(ExecutionInfo::current().unwrap().deployment_id, second_id);
                ran.fetch_add(1, Ordering::SeqCst);
                tokio::task::yield_now().await;
                assert_eq!(ExecutionInfo::current().unwrap().deployment_id, second_id);
                Ok(())
            })?;
            assert_eq!(observed.load(Ordering::SeqCst), 0);
            assert_eq!(ExecutionInfo::current().unwrap().deployment_id, first_id);
            task.await?;
            assert_eq!(observed.load(Ordering::SeqCst), 1);
            assert_eq!(ExecutionInfo::current().unwrap().deployment_id, first_id);
            Ok(())
        })
        .unwrap()
        .await
        .unwrap();
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn queued_cross_thread_abort_preserves_target_context_during_destruction() {
    struct DropCheck {
        id: vertx_rs::deployment::DeploymentId,
        dropped: Arc<AtomicUsize>,
    }
    impl Drop for DropCheck {
        fn drop(&mut self) {
            assert!(matches!(
                ExecutionInfo::current().map(|info| info.executor_thread),
                Some(ExecutorThread::EventLoop(_))
            ));
            assert_eq!(
                ExecutionInfo::current().unwrap().deployment_id,
                Some(self.id)
            );
            self.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }
    let vertx = Vertx::builder().event_loop_threads(1).build().unwrap();
    let (ctx, _) = capture(&vertx).await;
    let (entered, started) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let blocker = ctx
        .context()
        .unwrap()
        .spawn(async move {
            entered.send(()).ok();
            wait.recv().unwrap();
            Ok(())
        })
        .unwrap();
    started.await.unwrap();
    let dropped = Arc::new(AtomicUsize::new(0));
    let guard = DropCheck {
        id: ctx.id(),
        dropped: dropped.clone(),
    };
    let task = ctx
        .context()
        .unwrap()
        .spawn(async move {
            let _guard = guard;
            panic!("queued cancelled task was polled");
            #[allow(unreachable_code)]
            Ok(())
        })
        .unwrap();
    task.abort();
    assert!(!task.is_finished());
    assert_eq!(dropped.load(Ordering::SeqCst), 0);
    release.send(()).unwrap();
    assert!(matches!(task.await, Err(VertxError::TaskCancelled)));
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    blocker.await.unwrap();
    assert!(ExecutionInfo::current().is_none());
    vertx.close().await.unwrap();
}

#[derive(Clone, Copy)]
enum Submission {
    Local,
    CrossThread,
}

#[rstest]
#[case::local(Submission::Local)]
#[case::cross_thread(Submission::CrossThread)]
#[tokio::test]
async fn cancel_during_poll_preserves_ready_result(
    #[case] submission: Submission,
    #[values(Some(Ok(42)), Some(Err(VertxError::other("task error"))), None)] output: Option<
        Result<u32>,
    >,
    vertx: Vertx,
) {
    use std::future::poll_fn;
    use std::task::Poll;
    use std::time::Duration;

    let expected = output.as_ref().map(|result| match result {
        Ok(value) => Ok(*value),
        Err(error) => Err(error.to_string()),
    });
    let (entered, started) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let (destroyed, mut dropped) = oneshot::channel();
    let mut first = Some((entered, wait, output));
    let probe = std::mem::DropGuard::new(destroyed, |destroyed| destroyed.send(()).unwrap());
    let task = poll_fn(move |_| {
        let _ = &probe;
        let (entered, wait, output) = first.take().expect("cancelled task polled again");
        entered.send(()).unwrap();
        wait.recv_timeout(Duration::from_secs(3)).unwrap();
        match output {
            Some(result) => Poll::Ready(result),
            None => Poll::Pending,
        }
    });
    let handle = match submission {
        Submission::Local => call_on_context(&vertx, move |ctx| ctx.ctx.spawn_local(task))
            .await
            .unwrap(),
        Submission::CrossThread => capture(&vertx)
            .await
            .0
            .context()
            .unwrap()
            .spawn(task)
            .unwrap(),
    };
    started.await.unwrap();
    handle.abort();
    assert!(!handle.is_finished());
    release.send(()).unwrap();
    let result = handle.await;
    match expected {
        Some(expected) => assert_eq!(result.map_err(|error| error.to_string()), expected),
        None => assert!(matches!(result, Err(VertxError::TaskCancelled))),
    }
    dropped.try_recv().unwrap();
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn future_combinations_preserve_context_and_keep_spawned_tasks_independent() {
    use futures::{FutureExt, future};
    let vertx = Vertx::builder().event_loop_threads(1).build().unwrap();
    let (ctx, _) = capture(&vertx).await;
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
                future::ready(Err(VertxError::other("expected"))),
            ])
            .await;
            assert!(outcomes[0].is_ok());
            assert!(outcomes[1].is_err());
            let (value, remaining) = future::select_ok(vec![
                future::ready(Err::<u8, _>(VertxError::other("first failed"))).boxed(),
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
                future::select_ok(vec![future::ready(Err::<u8, _>(VertxError::other(
                    "all failed"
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
                future::ready(Err::<(), _>(VertxError::other("fail fast"))),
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
    vertx.close().await.unwrap();
}
