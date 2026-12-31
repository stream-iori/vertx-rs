use super::{Context, ContextId, ThreadIdentity, enter_thread, thread_identity};
use crate::deployment::DeploymentScope;
use crate::{DeploymentId, EventLoopId, Result, VertxError};
use std::sync::Arc;

#[rstest::rstest]
#[case::normal_return(false)]
#[case::unwind(true)]
#[tokio::test]
async fn nested_guards_restore_context_and_thread_identity(#[case] unwind: bool) {
    let vertx = crate::Vertx::builder()
        .event_loop_threads(1)
        .build()
        .unwrap();
    let make = || Context::new(EventLoopId(0), &vertx.inner, None, None);
    let (outer, inner) = (make(), make());
    let event_loop = ThreadIdentity::EventLoop(1, EventLoopId(0));
    let blocking = ThreadIdentity::Blocking {
        instance: 2,
        pool: crate::blocking_pool::PoolId::DEFAULT,
        slot: 0,
    };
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
            let _blocking = enter_thread(blocking);
            assert!(Context::current().unwrap().same(&inner));
            assert!(thread_identity() == Some(blocking));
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
    vertx.close().await.unwrap();
}
#[tokio::test]
async fn user_destructor_panic_restores_context() {
    struct PanicDrop {
        context: ContextId,
    }
    impl Drop for PanicDrop {
        fn drop(&mut self) {
            assert_eq!(Context::current().unwrap().id(), self.context);
            assert!(matches!(
                thread_identity(),
                Some(ThreadIdentity::EventLoop(..))
            ));
            panic!("injected user destructor panic");
        }
    }
    let vertx = crate::Vertx::builder()
        .event_loop_threads(1)
        .build()
        .unwrap();
    let scope = Arc::new(DeploymentScope::new(
        DeploymentId::next(),
        &vertx.inner.lifetime.scope,
        crate::deployment::DeploymentName::new("test", None),
    ));
    let ctx = Context::new(EventLoopId(0), &vertx.inner, Some(scope), None);
    let (ready, started) = tokio::sync::oneshot::channel();
    let probe = PanicDrop { context: ctx.id() };
    let task = ctx
        .spawn(async move {
            let _probe = probe;
            ready.send(()).unwrap();
            std::future::pending::<Result<()>>().await
        })
        .unwrap();
    started.await.unwrap();
    task.abort();
    assert!(matches!(task.await, Err(VertxError::Panic(_))));
    let id = ctx.id();
    ctx.spawn(async move {
        assert_eq!(Context::current().unwrap().id(), id);
        Ok(())
    })
    .unwrap()
    .await
    .unwrap();
    assert!(Context::current().is_none());
    vertx.close().await.unwrap();
    assert_eq!(vertx.diagnostics_snapshot().active_tasks, 0);
}

#[tokio::test]
async fn registration_and_stop_share_one_admission_transaction() {
    const RACE: crate::MessageAddress<()> = crate::MessageAddress::new("race");
    let vertx = crate::Vertx::builder()
        .event_loop_threads(1)
        .build()
        .unwrap();
    for _ in 0..50 {
        let scope = Arc::new(DeploymentScope::new(
            DeploymentId::next(),
            &vertx.inner.lifetime.scope,
            crate::deployment::DeploymentName::new("test", None),
        ));
        let ctx = Context::new(EventLoopId(0), &vertx.inner, Some(scope.clone()), None);
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let c = ctx.clone();
        let b = barrier.clone();
        let register = c
            .spawn(async move {
                b.wait();
                crate::EventLoopContext::try_current()?
                    .event_bus()
                    .consumer(&RACE)?
                    .register(|_| Ok(()))
            })
            .unwrap();
        let c = ctx.clone();
        let b = barrier.clone();
        let stop = std::thread::spawn(move || {
            b.wait();
            c.scope().begin_stop();
            c.scope().unregister_resources();
        });
        let result = register.await;
        stop.join().unwrap();
        // Check the route before awaiting the handler or dropping its handle.
        assert!(matches!(
            vertx.event_bus().send(&RACE, ()).await,
            Err(crate::VertxError::NoConsumer(_))
        ));
        match result {
            Ok(task) => assert!(matches!(
                task.wait_closed().await,
                Err(VertxError::DeploymentUnavailable(_))
            )),
            Err(crate::VertxError::DeploymentUnavailable(_)) => {}
            _ => panic!("unexpected registration outcome"),
        }
    }
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn rejected_dispatch_releases_its_task_registration() {
    let vertx = crate::Vertx::builder()
        .event_loop_threads(1)
        .build()
        .unwrap();
    let scope = Arc::new(DeploymentScope::new(
        DeploymentId::next(),
        &vertx.inner.lifetime.scope,
        crate::deployment::DeploymentName::new("test", None),
    ));
    let ctx = Context::new(EventLoopId(0), &vertx.inner, Some(scope.clone()), None);
    let (completion, mut joined) = tokio::sync::watch::channel(None);
    vertx
        .inner
        .executors
        .event_loops
        .finish_shutdown(Vec::new(), completion, None);
    joined.changed().await.unwrap();
    assert!(matches!(joined.borrow().as_ref(), Some(Ok(()))));
    assert!(matches!(
        ctx.spawn(async { Ok(()) }),
        Err(VertxError::VertxClosed)
    ));
    scope.work.begin_stop();
    let drain = scope.work.drain_tasks(std::time::Duration::from_secs(1));
    tokio::pin!(drain);
    assert!(
        futures::poll!(&mut drain).is_ready(),
        "rejected dispatch left pending tracked work"
    );
    assert_eq!(vertx.diagnostics_snapshot().active_tasks, 0);
    vertx.inner.executors.blocking.begin_stop();
    assert!(vertx.inner.executors.blocking.join_threads().is_empty());
}
