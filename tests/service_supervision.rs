use std::{future::pending, rc::Rc, sync::Arc, time::Duration};
use tokio::{sync::oneshot, time::timeout};
use vertx_rs::{
    EventLoopContext, Result, VertxError, VertxRuntime,
    deployment::{ServiceExitReason as Reason, ServiceStatus},
    diagnostics::DiagnosticsOptions,
};

fn runtime() -> VertxRuntime {
    VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(DiagnosticsOptions::default().with_enabled(false))
        .build()
        .unwrap()
}

#[tokio::test]
async fn readiness_requires_every_member_and_stop_is_repeatable() -> Result<()> {
    let runtime = runtime();
    let (release, wait) = oneshot::channel();
    let deployment = runtime
        .vertx()
        .deployer()
        .start(async move |ctx| {
            let local = Rc::new(42);
            ctx.spawn_critical("one", move |ready| async move {
                ready.mark_ready()?;
                tokio::task::yield_now().await;
                assert_eq!(*local, 42);
                pending().await
            })?;
            ctx.spawn_critical("two", move |ready| async move {
                wait.await.unwrap();
                ready.mark_ready()?;
                pending().await
            })?;
            let own = ctx.deployment().unwrap();
            assert!(matches!(
                own.wait_service_ready().await,
                Err(VertxError::WouldDeadlock)
            ));
            ctx.spawn(async { Err::<(), _>("ordinary") })?
                .await?
                .unwrap_err();
            Ok(())
        })
        .await?;
    assert!(matches!(
        deployment.service_status(),
        Some(ServiceStatus::Waiting(_))
    ));
    assert!(futures::poll!(Box::pin(deployment.wait_service_ready())).is_pending());
    release.send(()).unwrap();
    deployment.wait_service_ready().await?;
    assert!(matches!(
        deployment.service_status(),
        Some(ServiceStatus::Ready)
    ));
    assert!(futures::poll!(Box::pin(deployment.wait_service_exit())).is_pending());
    deployment.stop().await?;
    let exit = deployment.wait_service_exit().await?;
    assert!(matches!(exit.reason, Reason::Stopped));
    assert!(Arc::ptr_eq(&exit, &deployment.wait_service_exit().await?));
    runtime.close().await
}

#[tokio::test]
async fn startup_fault_interrupts_pending_start_and_rolls_back() -> Result<()> {
    let runtime = runtime();
    let result = timeout(
        Duration::from_secs(3),
        runtime.vertx().deployer().start(async |ctx| {
            ctx.spawn_critical("boot", |_ready| async {
                Err(VertxError::Other("boom".into()))
            })?;
            pending().await
        }),
    )
    .await
    .unwrap();
    assert!(
        matches!(result, Err(VertxError::ServiceFailed(exit)) if matches!(&exit.reason, Reason::Failed(VertxError::Other(e)) if e == "boom"))
    );
    assert!(runtime.vertx().deployments().is_empty());
    runtime.close().await
}

#[tokio::test]
async fn worker_failure_survives_late_observation_and_does_not_stop_deployment() -> Result<()> {
    let runtime = runtime();
    for case in 0..5 {
        let deployment = runtime
            .vertx()
            .deployer()
            .start_worker(move |ctx| async move {
                let task = ctx.spawn_critical("job", move |ready| async move {
                    match case {
                        0 => Ok(()),
                        1 => Err(VertxError::Other("business".into())),
                        2 => panic!("task panic"),
                        3 => {
                            drop(ready);
                            pending().await
                        }
                        _ => pending().await,
                    }
                })?;
                if case == 4 {
                    task.abort();
                }
                Ok(())
            })
            .await?;
        let exit = timeout(Duration::from_secs(3), deployment.wait_service_exit())
            .await
            .unwrap()?;
        assert_eq!(exit.deployment_id, deployment.id());
        assert_eq!(exit.task_name.as_deref(), Some("job"));
        assert!(exit.task_id.is_some());
        assert!(
            matches!(
                (case, &exit.reason),
                (0, Reason::UnexpectedReturn)
                    | (1, Reason::Failed(VertxError::Other(_)))
                    | (2, Reason::Panicked(_))
                    | (3, Reason::ReadinessAbandoned)
                    | (4, Reason::Cancelled)
            ),
            "{case} {exit:?}"
        );
        assert!(matches!(
            deployment.wait_service_ready().await,
            Err(VertxError::ServiceFailed(_))
        ));
        runtime
            .vertx()
            .deployment(deployment.id())
            .unwrap()
            .stop()
            .await?;
        assert!(Arc::ptr_eq(&exit, &deployment.wait_service_exit().await?));
    }
    runtime.close().await
}

#[tokio::test]
async fn critical_registration_is_start_only() -> Result<()> {
    let runtime = runtime();
    let service = runtime
        .vertx()
        .deployer()
        .start(async |ctx| {
            ctx.spawn(async {
                assert!(matches!(
                    EventLoopContext::try_current()
                        .unwrap()
                        .spawn_critical("late", |_| pending()),
                    Err(VertxError::ContextMismatch)
                ));
            })?
            .await?;
            Ok(())
        })
        .await?;
    assert!(service.service_status().is_none());
    assert!(matches!(
        service.wait_service_exit().await,
        Err(VertxError::NotSupervised(_))
    ));
    runtime.close().await
}

#[tokio::test]
async fn destructor_panic_and_simultaneous_exits_preserve_the_first_fault() -> Result<()> {
    let runtime = runtime();
    let deployment = runtime
        .vertx()
        .deployer()
        .start(async |ctx| {
            ctx.spawn_critical("first", |ready| async move {
                let _guard = std::mem::DropGuard::new((), |_| panic!("cleanup"));
                ready.mark_ready()?;
                pending().await
            })?;
            Ok(())
        })
        .await?;
    deployment.wait_service_ready().await?;
    deployment.stop().await?;
    let exit = deployment.wait_service_exit().await?;
    assert!(matches!(&exit.reason, Reason::Panicked(message) if message == "cleanup"));

    let both = runtime
        .vertx()
        .deployer()
        .start(async |ctx| {
            for name in ["a", "b"] {
                ctx.spawn_critical(name, |_| async { Ok(()) })?;
            }
            Ok(())
        })
        .await?;
    let (a, b) = tokio::join!(both.wait_service_exit(), both.wait_service_exit());
    assert!(Arc::ptr_eq(&a?, &b?));
    runtime.close().await
}

#[tokio::test]
async fn critical_panic_reports_once_with_the_same_task_identity() -> Result<()> {
    use vertx_rs::diagnostics::ErrorSource;
    let (send, mut events) = tokio::sync::mpsc::unbounded_channel();
    let runtime = VertxRuntime::builder()
        .diagnostics(DiagnosticsOptions::default().with_enabled(false))
        .exception_handler(move |event| {
            send.send((
                event.source,
                event.deployment_id,
                event.context_id,
                event.task_id,
                event.deployment_name.map(str::to_owned),
                event.task_name.map(str::to_owned),
                event.error.kind(),
            ))
            .unwrap();
        })
        .build()?;
    let deployment = runtime
        .vertx()
        .deployer()
        .start(async |ctx| {
            ctx.spawn_critical("scan", |ready| async move {
                ready.mark_ready()?;
                panic!("scan failed")
            })?;
            Ok(())
        })
        .await?;
    let exit = deployment.wait_service_exit().await?;
    assert!(matches!(exit.reason, Reason::Panicked(_)));
    deployment.stop().await?;
    runtime.close().await?;
    assert_eq!(
        events.try_recv().unwrap(),
        (
            ErrorSource::Task,
            Some(exit.deployment_id),
            exit.context_id,
            exit.task_id,
            Some(exit.deployment_name.to_string()),
            Some("scan".into()),
            "panic"
        )
    );
    assert!(events.try_recv().is_err());
    Ok(())
}

#[tokio::test]
async fn startup_and_cleanup_report_each_phase_once_for_same_named_services() -> Result<()> {
    use vertx_rs::{
        StopContext, Verticle,
        diagnostics::{ErrorPhase, ErrorSource},
    };
    struct Broken;
    impl Verticle for Broken {
        async fn start(&mut self, _: &EventLoopContext) -> Result<()> {
            Err(VertxError::Other("start".into()))
        }
        async fn stop(&mut self, _: &StopContext) -> Result<()> {
            Err(VertxError::Other("stop".into()))
        }
    }
    let (send, mut events) = tokio::sync::mpsc::unbounded_channel();
    let runtime = VertxRuntime::builder()
        .exception_handler(move |event| {
            assert_eq!(event.deployment_name, Some("index"));
            assert_eq!(event.source, ErrorSource::Lifecycle);
            send.send((
                event.deployment_id.unwrap(),
                event.phase,
                event.error.to_string(),
            ))
            .unwrap();
        })
        .build()?;
    let mut ids = std::collections::HashSet::new();
    for _ in 0..2 {
        let result = runtime
            .vertx()
            .deployer()
            .name("index")
            .deploy(Broken)
            .await;
        assert!(matches!(result, Err(VertxError::LifecycleFailed { .. })));
        let (id, phase, message) = events.try_recv().unwrap();
        assert!(ids.insert(id));
        assert_eq!(phase, ErrorPhase::Start);
        assert!(message.contains("start"));
        let (other, phase, message) = events.try_recv().unwrap();
        assert_eq!(id, other);
        assert_eq!(phase, ErrorPhase::Stop);
        assert!(message.contains("stop"));
    }
    runtime.close().await?;
    assert!(events.try_recv().is_err());
    Ok(())
}

#[tokio::test]
async fn business_failure_and_future_drop_panic_are_both_observable() -> Result<()> {
    struct Failing;
    impl Future for Failing {
        type Output = Result<()>;
        fn poll(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Self::Output> {
            std::task::Poll::Ready(Err(VertxError::Other("business".into())))
        }
    }
    impl Drop for Failing {
        fn drop(&mut self) {
            panic!("cleanup");
        }
    }
    let (send, mut events) = tokio::sync::mpsc::unbounded_channel();
    let runtime = VertxRuntime::builder()
        .exception_handler(move |event| {
            send.send((event.task_id, event.error.clone())).unwrap();
        })
        .build()?;
    let deployment = runtime
        .vertx()
        .deployer()
        .start(async |ctx| {
            ctx.spawn_critical("scan", |_| Failing)?;
            Ok(())
        })
        .await?;
    let exit = deployment.wait_service_exit().await?;
    assert!(matches!(&exit.reason, Reason::Failed(VertxError::Other(text)) if text == "business"));
    assert!(
        matches!(events.try_recv(), Ok((id, VertxError::Panic(message))) if id == exit.task_id && message == "cleanup")
    );
    runtime.close().await?;
    assert!(events.try_recv().is_err());
    Ok(())
}
