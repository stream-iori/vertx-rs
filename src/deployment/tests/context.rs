//! Logical context isolation, physical thread affinity and managed dispatch.

use super::support::{call_on_context, capture, capture_worker, runtime};
use rstest::rstest;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::oneshot;
use vertx_rs::{
    Result, VertxError, VertxRuntime, diagnostics::ExecutionInfo, diagnostics::ExecutorThread,
};

#[rstest]
#[tokio::test]
async fn raw_tokio_task_can_dispatch_to_its_own_event_loop(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    let (ctx, execution) = capture(vertx).await;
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
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn same_eventloop_send_spawn_switches_context_without_running_inline() {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let (first, _) = capture(vertx).await;
    let (second, _) = capture(vertx).await;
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
    runtime.close().await.unwrap();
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
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let (ctx, _) = capture(vertx).await;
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
    runtime.close().await.unwrap();
}

#[derive(Clone, Copy)]
enum Submission {
    Local,
    CrossThread,
    Worker,
}

#[rstest]
#[case::local(Submission::Local)]
#[case::cross_thread(Submission::CrossThread)]
#[case::worker(Submission::Worker)]
#[tokio::test]
async fn cancel_during_poll_preserves_ready_result(
    #[case] submission: Submission,
    #[values(Some(Ok(42)), Some(Err(VertxError::Other("task error".into()))), None)] output: Option<
        Result<u32>,
    >,
    runtime: VertxRuntime,
) {
    let vertx = runtime.vertx();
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
        Submission::Local => call_on_context(vertx, move |ctx| ctx.ctx.spawn_local(task))
            .await
            .unwrap(),
        Submission::CrossThread => capture(vertx)
            .await
            .0
            .context()
            .unwrap()
            .spawn(task)
            .unwrap(),
        Submission::Worker => capture_worker(vertx)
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
    runtime.close().await.unwrap();
}
