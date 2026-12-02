//! Logical context isolation, physical thread affinity and managed dispatch.

use super::support::{call_on_context, capture, capture_worker, local, vx, worker};
use rstest::rstest;
use std::cell::Cell;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;
use vertx_rs::{
    DeploymentId, ExecutionInfo, ExecutorThread, MessageAddress, RequestAddress, Result,
    ThreadingModel, Verticle, Vertx, VertxError,
};

#[rstest]
#[tokio::test]
async fn raw_tokio_task_can_dispatch_to_its_own_event_loop(vx: Vertx) {
    let (ctx, execution) = capture(&vx).await;
    let target = ctx.clone();
    let vertx = vx.clone();
    ctx.spawn(async move {
        let thread = std::thread::current().id();
        let id = execution.context_id;
        tokio::spawn(async move {
            assert!(ExecutionInfo::current().is_none());
            assert!(matches!(
                vertx.spawn_local(async { Ok(()) }),
                Err(VertxError::ContextMismatch)
            ));
            assert_eq!(std::thread::current().id(), thread);
            target
                .spawn(async move {
                    assert_eq!(ExecutionInfo::current().unwrap().context_id, id);
                    assert_eq!(std::thread::current().id(), thread);
                    Ok(())
                })?
                .await?;
            call_on_context(&vertx, move |vertx| {
                assert!(vertx.current_deployment().is_none());
                let execution = ExecutionInfo::current().unwrap();
                assert!(matches!(execution.thread, ExecutorThread::EventLoop(_)));
                assert_ne!(execution.context_id, id);
                assert_eq!(std::thread::current().id(), thread);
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
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn verticle_pinned_to_single_thread(vx: Vertx) {
    const AFFINITY: RequestAddress<(), u64> = RequestAddress::new("affinity");
    struct Affinity {
        samples: Arc<Mutex<Vec<std::thread::ThreadId>>>,
        non_send: Rc<Cell<u64>>,
    }
    impl Drop for Affinity {
        fn drop(&mut self) {
            self.samples
                .lock()
                .unwrap()
                .push(std::thread::current().id());
            assert!(ExecutionInfo::current().is_some());
        }
    }
    impl Verticle for Affinity {
        async fn start(&mut self, vertx: &Vertx) -> Result<()> {
            self.samples
                .lock()
                .unwrap()
                .push(std::thread::current().id());
            let (samples, count) = (self.samples.clone(), self.non_send.clone());
            let instance = vertx.clone();
            vertx
                .event_bus()
                .consumer(&AFFINITY)?
                .processor_local(move |env| {
                    let (samples, count, instance) =
                        (samples.clone(), count.clone(), instance.clone());
                    async move {
                        samples.lock().unwrap().push(std::thread::current().id());
                        tokio::task::yield_now().await;
                        instance.execute_blocking(|| Ok(42)).await?;
                        samples.lock().unwrap().push(std::thread::current().id());
                        count.set(count.get() + 1);
                        env.reply(count.get())
                    }
                })?;
            Ok(())
        }
        async fn stop(&mut self, _vertx: &Vertx) -> Result<()> {
            tokio::task::yield_now().await;
            self.samples
                .lock()
                .unwrap()
                .push(std::thread::current().id());
            Ok(())
        }
    }
    let samples = Arc::new(Mutex::new(Vec::new()));
    let s = samples.clone();
    let id = vx
        .deploy(move || {
            s.lock().unwrap().push(std::thread::current().id());
            Affinity {
                samples: s,
                non_send: Rc::new(Cell::new(0)),
            }
        })
        .await
        .unwrap();
    for i in 1..=20 {
        assert_eq!(vx.event_bus().request(&AFFINITY, ()).await.unwrap(), i);
    }
    id.stop().await.unwrap();
    {
        let s = samples.lock().unwrap();
        assert!(s.len() >= 44);
        assert!(s.iter().all(|t| *t == s[0]));
    }
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn verticle_can_hold_non_send_state_directly(vx: Vertx) {
    const INC: RequestAddress<(), u64> = RequestAddress::new("inc");
    vx.deploy(|| {
        local(|vertx| async move {
            let count = Cell::new(0u64);
            vertx.event_bus().consumer(&INC)?.handler(move |env| {
                count.set(count.get() + 1);
                env.reply(count.get())
            })?;
            Ok(())
        })
    })
    .await
    .unwrap();
    for n in 1..=3 {
        assert_eq!(vx.event_bus().request(&INC, ()).await.unwrap(), n);
    }
    vx.close().await.unwrap();
}

#[tokio::test]
async fn context_current_is_none_outside_vertx() {
    assert!(ExecutionInfo::current().is_none());
}

#[rstest]
#[tokio::test]
async fn context_introspection_event_loop_full(vx: Vertx) {
    let (deployment, info) = capture(&vx).await;
    assert_eq!(info.threading_model, ThreadingModel::EventLoop);
    assert_eq!(info.deployment_id, Some(deployment.id()));
    assert_eq!(
        info.thread,
        ExecutorThread::EventLoop(info.event_loop_id.unwrap())
    );
    assert!(ExecutionInfo::current().is_none());
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn context_introspection_worker_full(vx: Vertx) {
    vx.deploy_worker(|| {
        worker(|_| async move {
            let current = ExecutionInfo::current().unwrap();
            assert_eq!(current.threading_model, ThreadingModel::Worker);
            assert!(current.event_loop_id.is_none());
            assert!(matches!(
                ExecutionInfo::current().map(|info| info.thread),
                Some(ExecutorThread::Worker)
            ));
            let id = ExecutionInfo::current().unwrap().deployment_id;
            tokio::task::yield_now().await;
            assert_eq!(ExecutionInfo::current().unwrap().deployment_id, id);
            Ok(())
        })
    })
    .await
    .unwrap();
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn external_thread_can_spawn_on_an_existing_event_loop(vx: Vertx) {
    let (ctx, _) = capture(&vx).await;
    let (tx, rx) = oneshot::channel();
    let id = Some(ctx.id());
    std::thread::spawn(move || {
        ctx.spawn(async move {
            assert!(matches!(
                ExecutionInfo::current().map(|info| info.thread),
                Some(ExecutorThread::EventLoop(_))
            ));
            tx.send(ExecutionInfo::current().unwrap().deployment_id)
                .ok();
            Ok(())
        })
        .unwrap()
    })
    .join()
    .unwrap();
    assert_eq!(rx.await.unwrap(), id);
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn spawn_after_undeploy_returns_terminated(vx: Vertx) {
    let (ctx, _) = capture(&vx).await;
    ctx.stop().await.unwrap();
    assert!(matches!(
        ctx.spawn(async { Ok(()) }),
        Err(VertxError::DeploymentTerminated(_))
    ));
    vx.close().await.unwrap();
}

#[tokio::test]
async fn two_contexts_on_one_event_loop_never_leak_identity() {
    const A: RequestAddress<(), DeploymentId> = RequestAddress::new("a");
    const B: RequestAddress<(), DeploymentId> = RequestAddress::new("b");
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()
        .unwrap();
    for address in [&A, &B] {
        vx.deploy(move || {
            local(move |vertx| async move {
                let id = vertx.current_deployment().unwrap().id();
                vertx
                    .event_bus()
                    .consumer(address)?
                    .processor(move |env| async move {
                        for _ in 0..100 {
                            tokio::task::yield_now().await;
                            assert_eq!(ExecutionInfo::current().unwrap().deployment_id, Some(id));
                        }
                        env.reply(id)
                    })?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }
    let bus = vx.event_bus();
    let (a, b) = tokio::join!(bus.request(&A, ()), bus.request(&B, ()));
    assert_ne!(a.unwrap(), b.unwrap());
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn raw_tokio_spawn_has_no_logical_context(vx: Vertx) {
    vx.deploy(|| {
        local(|_| async move {
            let own = ExecutionInfo::current().unwrap().deployment_id;
            let thread = std::thread::current().id();
            tokio::spawn(async move {
                assert!(ExecutionInfo::current().is_none());
                assert_eq!(std::thread::current().id(), thread);
            })
            .await?;
            assert_eq!(ExecutionInfo::current().unwrap().deployment_id, own);
            Ok(())
        })
    })
    .await
    .unwrap();
    vx.close().await.unwrap();
}

#[tokio::test]
async fn local_spawn_and_subscription_ownership_on_one_event_loop() {
    const FIRST: MessageAddress<()> = MessageAddress::new("first");
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()
        .unwrap();
    let (first, _) = capture(&vx).await;
    let bus = vx.event_bus();
    let registration_bus = bus.clone();
    let consumer = first
        .spawn(async move { registration_bus.consumer(&FIRST) })
        .unwrap()
        .await
        .unwrap();
    let second = vx
        .deploy(|| {
            local(move |vertx| async move {
                let current = ExecutionInfo::current().unwrap();
                let state = Rc::new(Cell::new(0));
                let result = vertx
                    .spawn_local(async move {
                        tokio::task::yield_now().await;
                        assert_eq!(ExecutionInfo::current(), Some(current));
                        state.set(42);
                        Ok(state)
                    })?
                    .await?;
                assert_eq!(result.get(), 42);
                Ok(())
            })
        })
        .await
        .unwrap();
    let second = &second.members()[0];
    let owner = first.id();
    let receiver = second.id();
    let (processed, ready) = oneshot::channel();
    let handler = second
        .spawn(async move {
            let execution = ExecutionInfo::current().unwrap();
            assert_eq!(execution.deployment_id, Some(receiver));
            let thread = std::thread::current().id();
            let processed = Rc::new(Cell::new(Some(processed)));
            consumer.handler_local(move |_| {
                assert_eq!(ExecutionInfo::current(), Some(execution));
                assert_eq!(std::thread::current().id(), thread);
                if let Some(processed) = processed.take() {
                    processed.send(()).unwrap();
                }
                Ok(())
            })
        })
        .unwrap()
        .await
        .unwrap();
    bus.send(&FIRST, ()).await.unwrap();
    ready.await.unwrap();
    first.stop().await.unwrap();
    assert_ne!(owner, receiver);
    assert!(bus.try_send(&FIRST, ()).is_ok());
    second.stop().await.unwrap();
    assert!(matches!(
        handler.closed().await,
        Err(VertxError::DeploymentTerminated(id)) if id == receiver
    ));
    vx.close().await.unwrap();
}

#[tokio::test]
async fn spawn_local_requires_the_event_loop() {
    let vx = vx();
    vx.deploy_worker(|| {
        worker(|vertx| async move {
            assert!(matches!(
                vertx.spawn_local(async { Ok(()) }),
                Err(VertxError::ContextMismatch)
            ));
            Ok(())
        })
    })
    .await
    .unwrap();
    vx.close().await.unwrap();
}

#[tokio::test]
async fn same_eventloop_send_spawn_switches_context_without_running_inline() {
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let (first, _) = capture(&vx).await;
    let (second, _) = capture(&vx).await;
    let first_id = Some(first.id());
    let second_id = Some(second.id());
    let ran = Arc::new(AtomicUsize::new(0));
    let observed = ran.clone();
    first
        .spawn(async move {
            let thread = std::thread::current().id();
            assert_eq!(ExecutionInfo::current().unwrap().deployment_id, first_id);
            let task = second.spawn(async move {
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
    vx.close().await.unwrap();
}

#[tokio::test]
async fn queued_cross_thread_abort_preserves_target_context_during_destruction() {
    struct DropCheck {
        id: vertx_rs::DeploymentId,
        dropped: Arc<AtomicUsize>,
    }
    impl Drop for DropCheck {
        fn drop(&mut self) {
            assert!(matches!(
                ExecutionInfo::current().map(|info| info.thread),
                Some(ExecutorThread::EventLoop(_))
            ));
            assert_eq!(
                ExecutionInfo::current().unwrap().deployment_id,
                Some(self.id)
            );
            self.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let (ctx, _) = capture(&vx).await;
    let (entered, started) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let blocker = ctx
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
        .spawn(async move {
            let _guard = guard;
            panic!("queued cancelled task was polled");
            #[allow(unreachable_code)]
            Ok(())
        })
        .unwrap();
    task.cancel();
    assert!(!task.is_finished());
    assert_eq!(dropped.load(Ordering::SeqCst), 0);
    release.send(()).unwrap();
    assert!(matches!(task.await, Err(VertxError::TaskCancelled)));
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    blocker.await.unwrap();
    assert!(ExecutionInfo::current().is_none());
    vx.close().await.unwrap();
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
    vx: Vertx,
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
        Submission::Local => call_on_context(&vx, move |vertx| vertx.spawn_local(task))
            .await
            .unwrap(),
        Submission::CrossThread => capture(&vx).await.0.spawn(task).unwrap(),
        Submission::Worker => capture_worker(&vx).await.0.spawn(task).unwrap(),
    };
    started.await.unwrap();
    handle.cancel();
    assert!(!handle.is_finished());
    release.send(()).unwrap();
    let result = handle.await;
    match expected {
        Some(expected) => assert_eq!(result.map_err(|error| error.to_string()), expected),
        None => assert!(matches!(result, Err(VertxError::TaskCancelled))),
    }
    dropped.try_recv().unwrap();
    vx.close().await.unwrap();
}
