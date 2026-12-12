//! Business errors, panic recovery, hooks and retained cleanup failures.

use super::support::{call_on_context, capture, in_test_subprocess, local, runtime, worker};
use rstest::rstest;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use vertx_rs::{
    CloseStage, ExecutionInfo, MessageAddress, RequestAddress, Result, Verticle, Vertx, VertxError,
    VertxRuntime,
};

struct OnDrop<F: FnOnce()>(Option<F>);

impl<F: FnOnce()> Drop for OnDrop<F> {
    fn drop(&mut self) {
        self.0.take().unwrap()();
    }
}

#[rstest]
#[tokio::test]
async fn instance_rejects_exception_hook_updates_after_close(runtime: VertxRuntime) {
    runtime.set_exception_handler(|_| {}).unwrap();
    runtime.clear_exception_handler().unwrap();
    runtime.close().await.unwrap();
    assert!(matches!(
        runtime.set_exception_handler(|_| {}),
        Err(VertxError::VertxClosed)
    ));
    assert!(matches!(
        runtime.clear_exception_handler(),
        Err(VertxError::VertxClosed)
    ));
}

#[rstest]
#[tokio::test]
async fn exception_hook_update_after_stop_is_rejected_even_with_retained_handler(
    runtime: VertxRuntime,
) {
    let vx = runtime.vertx();
    const RETAINED: MessageAddress<()> = MessageAddress::new("retained-hook-owner");
    let (ready, registered) = oneshot::channel();
    let deployment = vx
        .deploy(local(move |vertx| async move {
            let handler = vertx.event_bus().consumer(&RETAINED)?.handler(|_| Ok(()))?;
            ready.send(handler).ok().unwrap();
            Ok(())
        }))
        .await
        .unwrap();
    let handler = registered.await.unwrap();
    deployment.stop().await.unwrap();
    let deployment = &deployment.members()[0];

    assert!(matches!(
        deployment.set_exception_handler(|_| {}),
        Err(VertxError::DeploymentTerminated(id)) if id == deployment.id()
    ));
    drop(handler);
    assert!(matches!(
        deployment.clear_exception_handler(),
        Err(VertxError::DeploymentTerminated(id)) if id == deployment.id()
    ));
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn exception_handler_destructor_can_reenter_its_slot() {
    if !in_test_subprocess("errors::exception_handler_destructor_can_reenter_its_slot") {
        return;
    }
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vx = runtime.vertx();
    let (ctx, _) = capture(vx).await;

    let runtime = Arc::new(runtime);
    let owner = Arc::downgrade(&runtime);
    let global = OnDrop(Some(move || {
        owner.upgrade().unwrap().clear_exception_handler().unwrap()
    }));
    runtime
        .set_exception_handler(move |_| {
            std::hint::black_box(&global);
        })
        .unwrap();
    runtime.set_exception_handler(|_| {}).unwrap();

    let handle = ctx.clone();
    let local = OnDrop(Some(move || handle.set_exception_handler(|_| {}).unwrap()));
    ctx.set_exception_handler(move |_| {
        std::hint::black_box(&local);
    })
    .unwrap();
    ctx.clear_exception_handler().unwrap();
    runtime.close().await.unwrap();
}

#[rstest]
#[case::context(false)]
#[case::global(true)]
#[tokio::test]
async fn exception_handler_destructor_panic_is_a_cleanup_error(
    runtime: VertxRuntime,
    #[case] global: bool,
) {
    let vx = runtime.vertx();
    let (ctx, _) = capture(vx).await;
    let probe = OnDrop(Some(|| panic!("hook destructor")));
    let hook = move |_: &VertxError| {
        std::hint::black_box(&probe);
    };
    if global {
        runtime.set_exception_handler(hook).unwrap();
        for _ in 0..2 {
            assert!(matches!(runtime.close().await,
                Err(VertxError::CleanupFailed(errors))
                    if matches!(errors.as_slice(), [VertxError::Panic(message)] if message == "hook destructor")
            ));
        }
        let snapshot = vx.diagnostics();
        assert_eq!(snapshot.close_stage, CloseStage::Failed);
        assert_eq!(snapshot.active_tasks, 0);
        assert!(snapshot.threads.is_empty());
    } else {
        ctx.set_exception_handler(hook).unwrap();
        assert!(
            matches!(ctx.stop().await, Err(VertxError::Panic(message)) if message == "hook destructor")
        );
        assert_eq!(vx.diagnostics().active_deployments, 0);
        // The next deployment exercises the instance after the isolated panic.
        let _ = capture(vx).await;
        runtime.close().await.unwrap();
    }
}

#[rstest]
#[tokio::test]
async fn instance_exception_handler_receives_message_errors(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const ERROR: MessageAddress<()> = MessageAddress::new("error");
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    runtime
        .set_exception_handler(move |e| {
            tx.send(e.to_string()).ok();
        })
        .unwrap();
    vx.deploy(local(|vertx| async move {
        vertx
            .event_bus()
            .consumer(&ERROR)?
            .handler(|_| Err(VertxError::Other("expected".into())))?;
        Ok(())
    }))
    .await
    .unwrap();
    vx.event_bus().send(&ERROR, ()).await.unwrap();
    assert!(rx.recv().await.unwrap().contains("expected"));
    runtime.close().await.unwrap();
}

#[rstest]
#[case::event_loop_error(false, false)]
#[case::event_loop_callback_panic(false, true)]
#[case::worker_error(true, false)]
#[case::worker_future_panic(true, true)]
#[tokio::test]
async fn message_error_and_panic_preserve_context_and_subscription(
    runtime: VertxRuntime,
    #[case] worker_context: bool,
    #[case] panic: bool,
) {
    let vx = runtime.vertx();
    const PANIC: RequestAddress<bool, u32> = RequestAddress::new("panic");
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    runtime
        .set_exception_handler(move |error| {
            tx.send((
                ExecutionInfo::current().unwrap().deployment_id,
                error.to_string(),
            ))
            .ok();
        })
        .unwrap();
    let start = move |vertx: Vertx| {
        let context = ExecutionInfo::current().unwrap().context_id;
        vertx
            .event_bus()
            .request_consumer(&PANIC)?
            .handler(move |env| {
                assert_eq!(ExecutionInfo::current().unwrap().context_id, context);
                let should_fail = *env.body();
                if should_fail && panic && !worker_context {
                    panic!("test panic in callback");
                }
                async move {
                    tokio::task::yield_now().await;
                    assert_eq!(ExecutionInfo::current().unwrap().context_id, context);
                    if should_fail {
                        assert!(!panic, "test panic in future");
                        return Err(VertxError::Other("expected message failure".into()));
                    }
                    env.reply(42u32)
                }
            })?;
        Ok(())
    };
    let id = if worker_context {
        vx.deploy_worker(worker(move |vertx| std::future::ready(start(vertx))))
            .await
            .unwrap()
    } else {
        vx.deploy(local(move |vertx| std::future::ready(start(vertx))))
            .await
            .unwrap()
    };
    assert!(matches!(
        vx.event_bus().request(&PANIC, true).await,
        Err(VertxError::ReplyClosed)
    ));
    let (owner, message) = rx.recv().await.unwrap();
    let deployment_id = id.members()[0].id();
    assert_eq!(owner, Some(deployment_id));
    assert!(message.contains(if panic {
        "test panic"
    } else {
        "expected message failure"
    }));
    assert_eq!(vx.event_bus().request(&PANIC, false).await.unwrap(), 42);
    // A successful subsequent response follows error reporting in this serial loop.
    assert!(
        matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ),
        "each failed message must report exactly once"
    );
    id.stop().await.unwrap();
    let snapshot = vx.diagnostics();
    assert_eq!(snapshot.active_deployments, 0);
    assert!(
        snapshot
            .deployments
            .iter()
            .all(|deployment| deployment.deployment_id != deployment_id)
    );
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn typed_subscription_uses_its_hook_then_falls_back_when_unconfigured(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const ADDRESS: RequestAddress<u32, u32> = RequestAddress::new("hook-configured");
    const FALLBACK: RequestAddress<u32, u32> = RequestAddress::new("hook-fallback");
    let (reports, mut received) = mpsc::unbounded_channel();
    let instance_reports = reports.clone();
    runtime
        .set_exception_handler(move |error| {
            instance_reports.send(("instance", error.clone())).unwrap();
        })
        .unwrap();
    vx.deploy(local(move |vertx| async move {
        let deployment = vertx.current_deployment().unwrap();
        let deployment_reports = reports.clone();
        deployment.set_exception_handler(move |error| {
            deployment_reports
                .send(("deployment", error.clone()))
                .unwrap();
        })?;
        let bus = vertx.event_bus();
        let mut configured = bus.request_consumer(&ADDRESS)?;
        configured.set_exception_handler(move |error| {
            reports.send(("subscription", error.clone())).unwrap();
            panic!("the exception hook itself failed");
        });
        let handle = move |request: vertx_rs::eventbus::Request<u32, u32>| {
            let command = *request.body();
            if command == 3 {
                deployment.clear_exception_handler()?;
            }
            match command {
                1..=3 => Err(VertxError::Other(command.to_string())),
                4 => request.fail(400, "business failure"),
                5 => panic!("synchronous callback failed"),
                value => request.reply(value * 2),
            }
        };
        let mut fallback = bus.request_consumer(&FALLBACK)?;
        fallback.set_exception_handler(|_| panic!("cleared before startup"));
        fallback.clear_exception_handler();
        configured.handler(handle.clone())?;
        fallback.handler(handle)?;
        Ok(())
    }))
    .await
    .unwrap();

    let bus = vx.event_bus();
    for (address, command, expected) in [
        (&ADDRESS, 1, "subscription"),
        (&FALLBACK, 2, "deployment"),
        (&FALLBACK, 3, "instance"),
    ] {
        assert!(matches!(
            bus.request(address, command).await,
            Err(VertxError::ReplyClosed)
        ));
        assert!(
            matches!(tokio::time::timeout(Duration::from_secs(2), received.recv()).await,
            Ok(Some((scope, VertxError::Other(message)))) if scope == expected && message == command.to_string())
        );
    }
    assert!(matches!(
        bus.request(&ADDRESS, 4).await,
        Err(VertxError::RecipientFailure { code: 400, .. })
    ));
    assert!(matches!(
        bus.request(&ADDRESS, 5).await,
        Err(VertxError::ReplyClosed)
    ));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), received.recv()).await,
        Ok(Some(("subscription", VertxError::Panic(message)))) if message == "synchronous callback failed"
    ));
    assert_eq!(bus.request(&ADDRESS, 21).await.unwrap(), 42);
    assert!(matches!(
        received.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn abort_reports_a_message_destructor_panic_through_the_subscription(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const DROP_PANIC: MessageAddress<()> = MessageAddress::new("drop-panic");
    let bus = vx.event_bus();
    let mut consumer = bus
        .consumer_with(
            &DROP_PANIC,
            vertx_rs::eventbus::ConsumerOptions::new().with_max_in_flight(1),
        )
        .unwrap();
    let (reports, mut received) = mpsc::unbounded_channel();
    let instance_reports = reports.clone();
    runtime
        .set_exception_handler(move |error| {
            instance_reports.send(("instance", error.clone())).unwrap();
        })
        .unwrap();
    consumer.set_exception_handler(move |error| {
        reports.send(("subscription", error.clone())).unwrap();
    });

    let (entered, mut started) = mpsc::unbounded_channel();
    let task = call_on_context(vx, move |_| {
        consumer.handler(move |_| {
            let entered = entered.clone();
            async move {
                let _probe = OnDrop(Some(|| panic!("message destructor failed")));
                entered.send(()).unwrap();
                std::future::pending::<Result<()>>().await
            }
        })
    })
    .await
    .unwrap();
    bus.send(&DROP_PANIC, ()).await.unwrap();
    started.recv().await.unwrap();
    bus.send(&DROP_PANIC, ()).await.unwrap();
    assert_eq!(vx.diagnostics().queued_messages, 1);
    runtime.close().await.unwrap();
    assert!(matches!(
        task.closed().await,
        Err(VertxError::TaskCancelled)
    ));
    assert!(
        matches!(received.try_recv(), Ok(("subscription", VertxError::Panic(message))) if message == "message destructor failed")
    );
    assert!(matches!(
        received.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    ));
    assert!(matches!(
        started.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    ));
}

#[rstest]
#[tokio::test]
async fn context_exception_handler_can_clear_itself_without_deadlock(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const FAIL: MessageAddress<()> = MessageAddress::new("fail");
    let global = Arc::new(AtomicUsize::new(0));
    let g = global.clone();
    runtime
        .set_exception_handler(move |_| {
            g.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
    let (tx, rx) = oneshot::channel();
    vx.deploy(local(move |vertx| async move {
        let tx = Mutex::new(Some(tx));
        let deployment = vertx.current_deployment().unwrap();
        let own = deployment.clone();
        deployment.set_exception_handler(move |_| {
            own.clear_exception_handler().unwrap();
            if let Some(tx) = tx.lock().unwrap().take() {
                tx.send(()).ok();
            }
        })?;
        vertx
            .event_bus()
            .consumer(&FAIL)?
            .handler(|_| Err(VertxError::Other("error".into())))?;
        Ok(())
    }))
    .await
    .unwrap();
    vx.event_bus().send(&FAIL, ()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), rx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(global.load(Ordering::SeqCst), 0);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn lifecycle_keeps_start_stop_and_drop_errors_and_source(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    struct Broken;
    impl Drop for Broken {
        fn drop(&mut self) {
            panic!("drop failure");
        }
    }
    impl Verticle for Broken {
        async fn start(&mut self, _vertx: &Vertx) -> Result<()> {
            Err(VertxError::StartFailed("start failure".into()))
        }
        async fn stop(&mut self, _vertx: &Vertx) -> Result<()> {
            Err(VertxError::Other("stop failure".into()))
        }
    }
    let error = vx.deploy(Broken).await.unwrap_err();
    assert!(
        std::error::Error::source(&error)
            .unwrap()
            .to_string()
            .contains("start failure")
    );
    let VertxError::LifecycleFailed { cause, cleanup } = error else {
        panic!("missing lifecycle errors")
    };
    assert!(matches!(*cause, VertxError::StartFailed(_)));
    assert!(
        matches!(&cleanup[..], [VertxError::Other(s), VertxError::Panic(p)] if s == "stop failure" && p == "drop failure")
    );
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn cancelled_child_fails_one_message_and_keeps_subscription_alive(runtime: VertxRuntime) {
    const CHECK: RequestAddress<bool, u32> = RequestAddress::new("child-cancellation");
    let (report, mut errors) = mpsc::unbounded_channel();
    runtime
        .set_exception_handler(move |error| report.send(error.clone()).unwrap())
        .unwrap();
    let vx = runtime.vertx();
    vx.deploy(local(|vertx| async move {
        vertx
            .event_bus()
            .request_consumer(&CHECK)?
            .handler_local(move |request| {
                let services = vertx.clone();
                async move {
                    if *request.body() {
                        let child = services.spawn_local(std::future::pending::<Result<()>>())?;
                        child.cancel();
                        child.await?;
                    }
                    request.reply(42)
                }
            })?;
        Ok(())
    }))
    .await
    .unwrap();
    let bus = vx.event_bus();
    assert!(matches!(
        bus.request(&CHECK, true).await,
        Err(VertxError::ReplyClosed)
    ));
    let error = tokio::time::timeout(Duration::from_secs(3), errors.recv())
        .await
        .unwrap();
    assert!(matches!(error, Some(VertxError::TaskCancelled)));
    assert_eq!(bus.request(&CHECK, false).await.unwrap(), 42);
    assert_eq!(vx.diagnostics().active_consumers, 1);
    runtime.close().await.unwrap();
    assert!(errors.try_recv().is_err());
}
