use super::{Context, ContextId, TaskResult, ThreadIdentity, enter_thread, thread_identity};
use crate::deployment::DeploymentScope;
use crate::{DeploymentId, EventLoopId, Result, TaskId, VertxError};
use std::future::Future;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};

#[tokio::test]
async fn deployment_rejects_hook_updates_after_sealing_with_live_context() {
    let runtime = crate::VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let id = DeploymentId::next();
    let scope = Arc::new(DeploymentScope::new(id, &vertx.inner.lifetime.scope));
    let ctx = Context::new_worker(&vertx.inner, scope);
    let deployment = ctx.deployment().unwrap();
    deployment.set_exception_handler(|_| {}).unwrap();
    ctx.seal_exception_handler().unwrap();

    assert!(matches!(
        deployment.set_exception_handler(|_| {}),
        Err(VertxError::DeploymentTerminated(owner)) if owner == id
    ));
    assert!(matches!(
        deployment.clear_exception_handler(),
        Err(VertxError::DeploymentTerminated(owner)) if owner == id
    ));
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn context_restored_when_send_future_moves_between_os_threads() {
    let runtime = crate::VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()
        .unwrap();
    let vx = runtime.vertx();
    let scope = Arc::new(DeploymentScope::new(
        DeploymentId::next(),
        &vx.inner.lifetime.scope,
    ));
    let ctx = Context::new_worker(&vx.inner, scope);
    let id = ctx.deployment_id();
    let mut polls = 0;
    let mut future = Box::pin(ctx.wrap(
        TaskId::next(),
        futures::future::poll_fn(move |_| {
            assert_eq!(Context::current().unwrap().deployment_id(), id);
            polls += 1;
            if polls == 2 {
                Poll::Ready(TaskResult::Finished(Ok(())))
            } else {
                Poll::Pending
            }
        }),
    ));
    let mut threads = Vec::new();
    for n in 0..2 {
        future = std::thread::spawn(move || {
            assert!(Context::current().is_none());
            let waker = futures::task::noop_waker();
            let mut cx = TaskContext::from_waker(&waker);
            assert_eq!(future.as_mut().poll(&mut cx).is_ready(), n == 1);
            assert!(Context::current().is_none());
            (future, std::thread::current().id())
        })
        .join()
        .map(|(f, t)| {
            threads.push(t);
            f
        })
        .unwrap();
    }
    assert_ne!(threads[0], threads[1]);
    drop(future);
    assert!(Context::current().is_none());
    runtime.close().await.unwrap();
}
#[rstest::rstest]
#[case::normal_return(false)]
#[case::unwind(true)]
#[tokio::test]
async fn nested_guards_restore_context_and_thread_identity(#[case] unwind: bool) {
    let runtime = crate::VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vx = runtime.vertx();
    let make = || {
        Context::new_worker(
            &vx.inner,
            Arc::new(DeploymentScope::new(
                DeploymentId::next(),
                &vx.inner.lifetime.scope,
            )),
        )
    };
    let (outer, inner) = (make(), make());
    let event_loop = ThreadIdentity::EventLoop(1, EventLoopId(0));
    let worker = ThreadIdentity::Worker(2);
    assert!(Context::current().is_none());
    assert!(thread_identity().is_none());
    {
        let _event_loop = enter_thread(event_loop);
        let _outer = outer.enter();
        assert!(Context::current().unwrap().same(&outer));
        assert!(thread_identity() == Some(event_loop));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _inner = inner.enter();
            assert!(thread_identity() == Some(event_loop));
            let _worker = enter_thread(worker);
            assert!(Context::current().unwrap().same(&inner));
            assert!(thread_identity() == Some(worker));
            if unwind {
                std::panic::panic_any("guard test");
            }
        }));
        if unwind {
            assert_eq!(
                result.unwrap_err().downcast_ref::<&str>(),
                Some(&"guard test")
            );
        } else {
            result.unwrap();
        }
        assert!(Context::current().unwrap().same(&outer));
        assert!(thread_identity() == Some(event_loop));
    }
    assert!(Context::current().is_none());
    assert!(thread_identity().is_none());
    runtime.close().await.unwrap();
}
#[rstest::rstest]
#[case::event_loop(false)]
#[case::worker(true)]
#[tokio::test]
async fn user_destructor_panic_releases_an_unpoisoned_execution_gate(#[case] worker: bool) {
    struct PanicDrop {
        context: ContextId,
        worker: bool,
    }
    impl Drop for PanicDrop {
        fn drop(&mut self) {
            assert_eq!(Context::current().unwrap().id(), self.context);
            assert_eq!(
                matches!(thread_identity(), Some(ThreadIdentity::Worker(_))),
                self.worker
            );
            panic!("injected user destructor panic");
        }
    }
    let runtime = crate::VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vx = runtime.vertx();
    let scope = Arc::new(DeploymentScope::new(
        DeploymentId::next(),
        &vx.inner.lifetime.scope,
    ));
    let ctx = if worker {
        Context::new_worker(&vx.inner, scope)
    } else {
        Context::new_event_loop(EventLoopId(0), &vx.inner, Some(scope))
    };
    let (ready, started) = tokio::sync::oneshot::channel();
    let probe = PanicDrop {
        context: ctx.id(),
        worker,
    };
    let task = ctx
        .spawn(async move {
            let _probe = probe;
            ready.send(()).unwrap();
            std::future::pending::<Result<()>>().await
        })
        .unwrap();
    started.await.unwrap();
    task.cancel();
    assert!(matches!(task.await, Err(VertxError::Panic(_))));
    if let super::Target::Worker {
        execution_gate: gate,
        ..
    } = &ctx.data.target
    {
        assert!(
            !gate.is_poisoned(),
            "user panic must not poison the Worker execution gate"
        );
    }
    let id = ctx.id();
    ctx.spawn(async move {
        assert_eq!(Context::current().unwrap().id(), id);
        Ok(())
    })
    .unwrap()
    .await
    .unwrap();
    assert!(Context::current().is_none());
    runtime.close().await.unwrap();
    assert_eq!(vx.diagnostics().active_tasks, 0);
}

#[tokio::test]
async fn registration_and_stop_share_one_admission_transaction() {
    const RACE: crate::MessageAddress<()> = crate::MessageAddress::new("race");
    let runtime = crate::VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()
        .unwrap();
    let vx = runtime.vertx();
    for _ in 0..50 {
        let scope = Arc::new(DeploymentScope::new(
            DeploymentId::next(),
            &vx.inner.lifetime.scope,
        ));
        let ctx = Context::new_worker(&vx.inner, scope.clone());
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let c = ctx.clone();
        let b = barrier.clone();
        let register = std::thread::spawn(move || {
            b.wait();
            let _entered = c.enter();
            c.instance_event_bus().consumer(&RACE)?.handler(|_| Ok(()))
        });
        let c = ctx.clone();
        let b = barrier.clone();
        let stop = std::thread::spawn(move || {
            b.wait();
            c.scope().request_stop();
            c.scope().unregister_resources();
        });
        let result = register.join().unwrap();
        stop.join().unwrap();
        // Check the route before awaiting the handler or dropping its handle.
        assert!(matches!(
            vx.event_bus().send(&RACE, ()).await,
            Err(crate::VertxError::NoConsumer(_))
        ));
        match result {
            Ok(task) => assert!(matches!(
                task.closed().await,
                Err(VertxError::DeploymentTerminated(_))
            )),
            Err(crate::VertxError::DeploymentTerminated(_)) => {}
            _ => panic!("unexpected registration outcome"),
        }
    }
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn rejected_dispatch_releases_its_task_registration() {
    let runtime = crate::VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vx = runtime.vertx();
    let scope = Arc::new(DeploymentScope::new(
        DeploymentId::next(),
        &vx.inner.lifetime.scope,
    ));
    let ctx = Context::new_event_loop(EventLoopId(0), &vx.inner, Some(scope.clone()));
    let (completion, mut joined) = tokio::sync::watch::channel(None);
    vx.inner
        .executors
        .event_loops
        .finish_shutdown(Vec::new(), completion, None);
    joined.changed().await.unwrap();
    assert!(matches!(joined.borrow().as_ref(), Some(Ok(()))));
    assert!(matches!(
        ctx.spawn(async { Ok(()) }),
        Err(VertxError::VertxClosed)
    ));
    scope.work.request_stop();
    let drain = scope.work.drain_tasks(std::time::Duration::from_secs(1));
    tokio::pin!(drain);
    assert!(
        futures::poll!(&mut drain).is_ready(),
        "rejected dispatch left pending tracked work"
    );
    assert_eq!(vx.diagnostics().active_tasks, 0);
    assert!(vx.inner.executors.workers.shutdown().await.is_empty());
}
