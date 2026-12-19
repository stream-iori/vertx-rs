use super::WorkerPool;
use crate::{ContextId, TaskId, VertxError};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use tokio::runtime::Handle;
use tokio::sync::oneshot;

mod scheduling {
    //! Wake coalescing and deterministic migration between OS threads.
    use super::*;

    #[tokio::test]
    async fn wakes_during_poll_are_coalesced_and_late_wakes_are_ignored() {
        let mut pool = WorkerPool::new(2, 1001).unwrap();
        let (send, receive) = oneshot::channel::<Waker>();
        let mut send = Some(send);
        let release = Arc::new(std::sync::Barrier::new(2));
        let gate = release.clone();
        let polls = Arc::new(AtomicUsize::new(0));
        let count = polls.clone();
        let task = pool
            .spawn(
                TaskId::next(),
                ContextId(1),
                Handle::current(),
                futures::future::poll_fn(move |cx| {
                    if count.fetch_add(1, Ordering::SeqCst) == 0 {
                        send.take().unwrap().send(cx.waker().clone()).ok();
                        gate.wait();
                        Poll::Pending
                    } else {
                        Poll::Ready(Ok(()))
                    }
                }),
            )
            .unwrap();
        let wake = receive.await.unwrap();
        for _ in 0..1000 {
            wake.wake_by_ref();
        }
        release.wait();
        task.await.unwrap();
        assert_eq!(polls.load(Ordering::SeqCst), 2);
        wake.wake_by_ref();
        pool.shutdown().await;
        assert_eq!(pool.thread_ids().count(), 0);
        // A retained waker must not keep pool threads alive or enqueue new work.
        wake.wake_by_ref();
        assert!(pool.scheduler.ready_is_empty());
    }

    #[rstest::rstest]
    #[case::pending(false)]
    #[case::ready(true)]
    #[tokio::test]
    async fn cancel_during_poll_prevents_a_wake_from_polling_again(#[case] returns_ready: bool) {
        struct DropProbe(Arc<AtomicUsize>);
        impl Drop for DropProbe {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        let pool = WorkerPool::new(1, 1005).unwrap();
        let (entered, first_poll) = oneshot::channel::<Waker>();
        let (release, wait) = std::sync::mpsc::channel();
        let polls = Arc::new(AtomicUsize::new(0));
        let count = polls.clone();
        let dropped = Arc::new(AtomicUsize::new(0));
        let probe = DropProbe(dropped.clone());
        let task = pool
            .spawn(
                TaskId::next(),
                ContextId(1),
                Handle::current(),
                async move {
                    let _probe = probe;
                    let mut entered = Some(entered);
                    futures::future::poll_fn(move |cx| {
                        count.fetch_add(1, Ordering::SeqCst);
                        let Some(entered) = entered.take() else {
                            return Poll::Ready(Ok(()));
                        };
                        entered.send(cx.waker().clone()).unwrap();
                        wait.recv().unwrap();
                        if returns_ready {
                            Poll::Ready(Ok(()))
                        } else {
                            Poll::Pending
                        }
                    })
                    .await
                },
            )
            .unwrap();
        let wake = first_poll.await.unwrap();
        wake.wake_by_ref();
        task.abort();
        wake.wake_by_ref();
        assert!(!task.is_finished());
        release.send(()).unwrap();

        let result = tokio::time::timeout(std::time::Duration::from_secs(2), task).await;
        if returns_ready {
            result.unwrap().unwrap();
        } else {
            assert!(matches!(result.unwrap(), Err(VertxError::TaskCancelled)));
        }
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
        assert!(pool.shutdown().await.is_empty());
    }

    #[tokio::test]
    async fn a_busy_lane_returns_to_the_tail_behind_other_ready_work() {
        let pool = WorkerPool::new(1, 1011).unwrap();
        let (entered, started) = oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let mut entered = Some(entered);
        let turns = Arc::new(AtomicUsize::new(0));
        let seen = turns.clone();
        let busy = pool
            .spawn(
                TaskId::next(),
                ContextId(1),
                Handle::current(),
                std::future::poll_fn(move |cx| {
                    if let Some(entered) = entered.take() {
                        entered.send(()).unwrap();
                        wait.recv_timeout(std::time::Duration::from_secs(2))
                            .unwrap();
                        cx.waker().wake_by_ref();
                        return Poll::Pending;
                    }
                    Poll::Ready(Ok(seen.load(Ordering::SeqCst)))
                }),
            )
            .unwrap();
        started.await.unwrap();
        let other = pool
            .spawn(
                TaskId::next(),
                ContextId(2),
                Handle::current(),
                async move {
                    turns.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                },
            )
            .unwrap();
        release.send(()).unwrap();
        assert_eq!(busy.await.unwrap(), 1);
        other.await.unwrap();
        assert!(pool.shutdown().await.is_empty());
    }

    #[tokio::test]
    async fn a_pending_future_can_resume_on_a_different_os_thread() {
        let pool = WorkerPool::new(2, 1002).unwrap();
        let (send, receive) = oneshot::channel();
        let mut send = Some(send);
        let mut first = None;
        let task = pool
            .spawn(
                TaskId::next(),
                ContextId(1),
                Handle::current(),
                futures::future::poll_fn(move |cx| {
                    let thread = std::thread::current().id();
                    match first {
                        None => {
                            first = Some(thread);
                            send.take().unwrap().send((thread, cx.waker().clone())).ok();
                            Poll::Pending
                        }
                        Some(first) => {
                            assert_ne!(thread, first);
                            Poll::Ready(Ok(()))
                        }
                    }
                }),
            )
            .unwrap();
        let (first, wake) = receive.await.unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let (release, wait) = std::sync::mpsc::channel();
        let wait = Arc::new(Mutex::new(wait));
        let (blocked, blocking) = oneshot::channel();
        let blocked = Arc::new(Mutex::new(Some(blocked)));
        let mut jobs = Vec::new();
        for id in 2..=3 {
            let (barrier, wait, blocked) = (barrier.clone(), wait.clone(), blocked.clone());
            jobs.push(
                pool.spawn(
                    TaskId::next(),
                    ContextId(id),
                    Handle::current(),
                    async move {
                        barrier.wait();
                        if std::thread::current().id() == first {
                            blocked.lock().unwrap().take().unwrap().send(()).ok();
                            wait.lock().unwrap().recv().unwrap();
                        }
                        Ok(())
                    },
                )
                .unwrap(),
            );
        }
        blocking.await.unwrap();
        wake.wake();
        let result = tokio::time::timeout(std::time::Duration::from_secs(2), task).await;
        release.send(()).unwrap();
        result.unwrap().unwrap();
        for job in jobs {
            job.await.unwrap();
        }
        pool.shutdown().await;
    }
}

mod shutdown {
    //! Join errors and abandoned result destructors.
    use super::*;

    #[rstest::rstest]
    #[case::single(1)]
    #[case::multiple(8)]
    #[tokio::test]
    async fn close_allows_accepted_work_to_wake_and_releases_idle_threads(#[case] workers: usize) {
        let mut pool = WorkerPool::new(workers, 1010).unwrap();
        let (entered, started) = oneshot::channel();
        let (release, wait) = oneshot::channel();
        let task = pool
            .spawn(
                TaskId::next(),
                ContextId(1),
                Handle::current(),
                async move {
                    entered.send(()).unwrap();
                    wait.await.unwrap();
                    tokio::task::yield_now().await;
                    Ok(42)
                },
            )
            .unwrap();
        started.await.unwrap();
        pool.begin_stop();
        assert!(matches!(
            pool.spawn(TaskId::next(), ContextId(2), Handle::current(), async {
                Ok(())
            }),
            Err(VertxError::VertxClosed)
        ));
        release.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            assert_eq!(task.await.unwrap(), 42);
            assert!(pool.shutdown().await.is_empty());
        })
        .await
        .unwrap();
        assert_eq!(pool.thread_ids().count(), 0);
    }

    #[rstest::rstest]
    #[case::future_result(false)]
    #[case::blocking_result(true)]
    #[tokio::test]
    async fn abandoned_results_with_panicking_destructors_do_not_kill_workers(
        #[case] blocking: bool,
    ) {
        struct PanicDrop;
        impl Drop for PanicDrop {
            fn drop(&mut self) {
                panic!("abandoned result destructor");
            }
        }
        if blocking {
            let vertx = crate::Vertx::builder()
                .event_loop_threads(1)
                .worker_threads(1)
                .default_blocking_pool(crate::runtime::BlockingPoolOptions::new(1, 2))
                .build()
                .unwrap();
            let (release, wait) = std::sync::mpsc::channel();
            let result = vertx
                .spawn_blocking(move || {
                    wait.recv().unwrap();
                    PanicDrop
                })
                .unwrap();
            drop(result);
            release.send(()).unwrap();
            vertx.spawn_blocking(|| ()).unwrap().await.unwrap();
            vertx.close().await.unwrap();
            return;
        }
        let pool = WorkerPool::new(1, 1003).unwrap();
        let (release, wait) = oneshot::channel();
        let task = pool
            .spawn(
                TaskId::next(),
                ContextId(1),
                Handle::current(),
                async move {
                    wait.await.unwrap();
                    Ok(PanicDrop)
                },
            )
            .unwrap();
        drop(task);
        release.send(()).unwrap();
        // One Worker and the same lane: completion follows the result's Drop.
        pool.spawn(TaskId::next(), ContextId(1), Handle::current(), async {
            Ok(())
        })
        .unwrap()
        .await
        .unwrap();
        pool.shutdown().await;
    }
}
