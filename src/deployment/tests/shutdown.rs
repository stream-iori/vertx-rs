//! Stop/close ordering, deadlines, joins and deadlock rejection.

use super::support::{capture, capture_worker, report_on_thread_exit};
use rstest::rstest;
use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{ExecutionInfo, Result, ShutdownOptions, ThreadingModel, Vertx, VertxError};

#[rstest]
#[case::event_loop(ThreadingModel::EventLoop)]
#[case::worker(ThreadingModel::Worker)]
#[tokio::test]
async fn managed_task_can_start_close_and_transfer_the_waiter(#[case] model: ThreadingModel) {
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let (deployment, _) = match model {
        ThreadingModel::EventLoop => capture(&vx).await,
        ThreadingModel::Worker => capture_worker(&vx).await,
    };
    let mut observer = Box::pin(vx.closed());
    assert!(futures::poll!(&mut observer).is_pending());
    assert!(!vx.is_admission_closed());

    let (report, mut exited) = oneshot::channel();
    let vertx = vx.clone();
    let closed = deployment
        .context()
        .unwrap()
        .spawn(async move {
            assert_eq!(ExecutionInfo::current().unwrap().threading_model, model);
            assert!(matches!(observer.await, Err(VertxError::WouldDeadlock)));
            assert!(!vertx.is_admission_closed());
            report_on_thread_exit(report);
            Ok(vertx.close())
        })
        .unwrap()
        .await
        .unwrap();
    assert!(vx.is_admission_closed());

    tokio::time::timeout(Duration::from_secs(3), closed)
        .await
        .unwrap()
        .unwrap();
    exited.try_recv().unwrap();
    vx.closed().await.unwrap();
}

#[tokio::test]
async fn saturated_worker_pool_does_not_prevent_close_timeout_or_later_cleanup() {
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .shutdown_options(ShutdownOptions {
            task_drain_grace: Duration::from_millis(15),
        })
        .build()
        .unwrap();
    let (ctx, _) = capture_worker(&vx).await;
    let (entered, started) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    ctx.context()
        .unwrap()
        .spawn(async move {
            entered.send(()).ok();
            wait.recv().unwrap();
            Ok(())
        })
        .unwrap();
    started.await.unwrap();
    let result = tokio::time::timeout(Duration::from_millis(30), vx.close()).await;
    release.send(()).unwrap();
    assert!(result.is_err());
    tokio::time::timeout(Duration::from_secs(3), vx.closed())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn raw_tokio_task_on_owned_eventloop_cannot_wait_for_its_own_close() {
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let (ctx, _) = capture(&vx).await;
    let owner = vx.clone();
    ctx.context()
        .unwrap()
        .spawn(async move {
            let thread = std::thread::current().id();
            tokio::spawn(async move {
                assert!(ExecutionInfo::current().is_none());
                assert_eq!(std::thread::current().id(), thread);
                assert!(matches!(
                    owner.closed().await,
                    Err(VertxError::WouldDeadlock)
                ));
                assert!(!owner.is_admission_closed());
                assert!(matches!(
                    tokio::time::timeout(Duration::from_secs(3), owner.close()).await,
                    Ok(Err(VertxError::WouldDeadlock))
                ));
            })
            .await
            .unwrap();
            Ok(())
        })
        .unwrap()
        .await
        .unwrap();
    assert!(vx.is_admission_closed());
    vx.closed().await.unwrap();
}

#[tokio::test]
async fn close_joins_every_eventloop_even_with_retained_contexts_and_task_handles() {
    struct ExitCount(Arc<AtomicUsize>);
    impl Drop for ExitCount {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    thread_local! {
        static EXIT_COUNT: RefCell<Option<ExitCount>> = const { RefCell::new(None) };
    }
    let vx = Vertx::builder()
        .event_loop_threads(2)
        .worker_threads(1)
        .build()
        .unwrap();
    let exited = Arc::new(AtomicUsize::new(0));
    let mut contexts = Vec::new();
    let mut tasks = Vec::new();
    for _ in 0..2 {
        let (ctx, _) = capture(&vx).await;
        let count = exited.clone();
        let (entered, started) = oneshot::channel();
        tasks.push(
            ctx.context()
                .unwrap()
                .spawn(async move {
                    EXIT_COUNT.with(|slot| *slot.borrow_mut() = Some(ExitCount(count)));
                    entered.send(()).ok();
                    std::future::pending::<Result<()>>().await
                })
                .unwrap(),
        );
        started.await.unwrap();
        contexts.push(ctx);
    }
    vx.close().await.unwrap();
    assert_eq!(exited.load(Ordering::SeqCst), 2);
    for task in tasks {
        assert!(task.is_finished());
        assert!(matches!(task.await, Err(VertxError::TaskCancelled)));
    }
    for ctx in contexts {
        assert!(
            ctx.context()
                .and_then(|context| context.spawn(async { Ok(()) }))
                .is_err()
        );
    }
    vx.close().await.unwrap();
}

#[tokio::test]
async fn eventloop_can_await_close_of_a_different_vertx_instance() {
    let first = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let second = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let (ctx, _) = capture(&first).await;
    let id = Some(ctx.id());
    let target = second.clone();
    ctx.context()
        .unwrap()
        .spawn(async move {
            target.close().await?;
            assert_eq!(ExecutionInfo::current().unwrap().deployment_id, id);
            Ok(())
        })
        .unwrap()
        .await
        .unwrap();
    assert!(second.is_admission_closed());
    assert!(!first.is_admission_closed());
    first.close().await.unwrap();
}
