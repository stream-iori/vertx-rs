//! Synchronous exception handlers, panic isolation and retained cleanup failures.

use super::support::{call_on_context, local, vertx, worker};
use rstest::rstest;
use std::time::Duration;
use tokio::sync::mpsc;
use vertx_rs::diagnostics::{DiagnosticsOptions, ErrorSource, ExecutorThread};
use vertx_rs::eventbus::{MessageAddress, RequestAddress};
use vertx_rs::task::JoinError;
use vertx_rs::{EventLoopContext, Result, Verticle, Vertx, VertxError};

struct OnDrop<F: FnOnce()>(Option<F>);

impl<F: FnOnce()> Drop for OnDrop<F> {
    fn drop(&mut self) {
        self.0.take().unwrap()();
    }
}

#[inline(never)]
fn panic_in_business_code() -> u32 {
    panic!("sensor offline")
}

#[tokio::test]
async fn panic_trace_is_shared_by_handler_and_join_after_await() {
    let (vertx, mut reports) = super::support::reporting_vertx();
    let job = vertx
        .spawn(async {
            tokio::task::yield_now().await;
            panic_in_business_code()
        })
        .unwrap();
    let joined: VertxError = job.await.unwrap_err().into();
    let (_, reported) = reports.try_recv().unwrap();
    vertx.close().await.unwrap();

    let trace = joined.trace().unwrap();
    assert!(std::ptr::eq(trace, reported.trace().unwrap()));
    assert!(trace.location.contains("errors.rs:"));
    assert_eq!(
        trace.backtrace.status(),
        std::backtrace::BacktraceStatus::Captured
    );
    assert!(
        trace
            .backtrace
            .to_string()
            .contains("panic_in_business_code")
    );
}

#[test]
fn returned_failures_capture_the_conversion_site_and_keep_it_through_cleanup() {
    let line = line!() + 1;
    let cause = VertxError::other("storage");
    let failure = VertxError::LifecycleFailed {
        cause: Box::new(cause.clone()),
        cleanup: vec![VertxError::TaskCancelled],
    };
    let trace = failure.trace().unwrap();
    assert!(std::ptr::eq(trace, cause.trace().unwrap()));
    assert!(
        trace.location.starts_with(&format!("{}:{line}:", file!())),
        "{}",
        trace.location
    );
    assert!(VertxError::RequestTimeout(Duration::ZERO).trace().is_none());
    assert!(
        VertxError::RequestRejected {
            code: 400,
            message: "input".into()
        }
        .trace()
        .is_none()
    );
}

#[tokio::test]
async fn panic_policy_preserves_the_hook_or_aborts_after_printing() {
    const CHILD: &str = "VERTX_RS_PANIC_CHILD";
    if let Ok(mode) = std::env::var(CHILD) {
        std::panic::set_hook(Box::new(|_| eprintln!("previous hook ran")));
        if mode == "abort" {
            vertx_rs::diagnostics::enable_process_abort_on_panic();
        }
        let vertx = vertx();
        let rejection = vertx.spawn(async { Err::<(), _>("bad input") }).unwrap();
        assert_eq!(rejection.await.unwrap(), Err("bad input"));
        eprintln!("business error returned");
        let job = vertx.spawn_blocking(panic_in_business_code).unwrap();
        assert!(job.await.unwrap_err().is_panic());
        eprintln!("continued after panic");
        vertx.close().await.unwrap();
        return;
    }

    for mode in ["isolate", "abort"] {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "errors::panic_policy_preserves_the_hook_or_aborts_after_printing",
                "--nocapture",
            ])
            .env(CHILD, mode)
            .env("RUST_BACKTRACE", "0")
            .env("RUST_LIB_BACKTRACE", "0")
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        for expected in [
            "business error returned",
            "errors.rs:",
            "stack backtrace:",
            "panic_in_business_code",
        ] {
            assert!(
                stderr.contains(expected),
                "{mode} missing {expected}: {stderr}"
            );
        }
        let isolated = mode == "isolate";
        assert_eq!(output.status.success(), isolated, "{stderr}");
        assert_eq!(
            stderr.contains("continued after panic"),
            isolated,
            "{stderr}"
        );
        assert_eq!(
            stderr.matches("previous hook ran").count(),
            usize::from(isolated),
            "{stderr}"
        );
        if !isolated {
            assert!(stderr.contains("sensor offline"), "{stderr}");
            #[cfg(unix)]
            {
                use std::os::unix::process::ExitStatusExt;
                assert_eq!(output.status.signal(), Some(6), "{stderr}");
            }
        }
    }
}

#[tokio::test]
async fn business_errors_stay_in_task_outputs_and_panics_also_reach_the_handler() {
    let (vertx, mut reports) = super::support::reporting_vertx();
    assert_eq!(
        vertx
            .spawn(async { Err::<(), _>("business") })
            .unwrap()
            .await
            .unwrap(),
        Err("business")
    );
    assert_eq!(
        vertx
            .spawn_blocking(|| Err::<(), _>("business"))
            .unwrap()
            .await
            .unwrap(),
        Err("business")
    );
    assert!(reports.try_recv().is_err());
    assert!(
        vertx
            .spawn(async { panic!("task") })
            .unwrap()
            .await
            .unwrap_err()
            .is_panic()
    );
    let (info, error) = reports.try_recv().unwrap();
    assert!(matches!(info.executor_thread, ExecutorThread::EventLoop(_)));
    assert!(matches!(error, VertxError::Panic(s) if s.message == "task"));
    assert!(
        vertx
            .spawn_blocking(|| panic!("blocking"))
            .unwrap()
            .await
            .unwrap_err()
            .is_panic()
    );
    let (info, error) = reports.try_recv().unwrap();
    assert_eq!(info.executor_thread, ExecutorThread::Blocking);
    assert!(matches!(error, VertxError::Panic(s) if s.message == "blocking"));
    vertx.close().await.unwrap();
    assert!(reports.try_recv().is_err());
}

#[tokio::test]
async fn handler_can_replace_and_clear_itself_without_affecting_other_contexts() {
    if !super::support::in_test_subprocess(
        "errors::handler_can_replace_and_clear_itself_without_affecting_other_contexts",
    ) {
        return;
    }
    let (tx, mut rx) = mpsc::unbounded_channel();
    let fallback = tx.clone();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .exception_handler(move |_| {
            fallback.send("instance").unwrap();
        })
        .build()
        .unwrap();
    vertx
        .deploy(local(move |ctx| async move {
            ctx.set_exception_handler(move |_| {
                tx.send("first").unwrap();
                let tx = tx.clone();
                EventLoopContext::try_current()
                    .unwrap()
                    .set_exception_handler(move |_| {
                        tx.send("second").unwrap();
                        EventLoopContext::try_current()
                            .unwrap()
                            .clear_exception_handler()
                            .unwrap();
                    })
                    .unwrap();
            })?;
            assert!(
                ctx.spawn(async { panic!("one") })?
                    .await
                    .unwrap_err()
                    .is_panic()
            );
            assert!(
                ctx.vertx()
                    .spawn(async { panic!("external") })?
                    .await
                    .unwrap_err()
                    .is_panic()
            );
            assert!(
                ctx.spawn(async { panic!("two") })?
                    .await
                    .unwrap_err()
                    .is_panic()
            );
            assert!(
                ctx.spawn(async { panic!("three") })?
                    .await
                    .unwrap_err()
                    .is_panic()
            );
            Ok(())
        }))
        .await
        .unwrap();
    vertx.close().await.unwrap();
    for expected in ["first", "instance", "second", "instance"] {
        assert_eq!(rx.try_recv().unwrap(), expected);
    }
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn blocking_reports_on_its_pool_with_the_original_local_context() {
    let (vertx, mut fallback) = super::support::reporting_vertx();
    let (tx, mut reports) = mpsc::unbounded_channel();
    vertx
        .deploy(local(move |ctx| async move {
            ctx.set_exception_handler(move |event| {
                let error = event.error;
                assert_eq!(event.source, ErrorSource::Blocking);
                tx.send((event.execution_info.unwrap(), error.kind()))
                    .unwrap();
            })?;
            let job = ctx.spawn_blocking(|| panic!("blocking failed"))?;
            assert!(job.await.unwrap_err().is_panic());
            let (info, kind) = reports.try_recv().unwrap();
            assert_eq!(info.context_id, ctx.id());
            assert!(info.event_loop_id.is_some());
            assert_eq!(info.executor_thread, ExecutorThread::Blocking);
            assert_eq!(kind, "panic");
            Ok(())
        }))
        .await
        .unwrap();
    vertx.close().await.unwrap();
    assert!(fallback.try_recv().is_err());
}

#[rstest]
#[case::no_handler(false)]
#[case::handler_panicked(true)]
#[tokio::test]
async fn logging_preserves_the_original_failure_even_without_diagnostics(#[case] broken: bool) {
    use tracing::instrument::WithSubscriber;
    let logs = super::support::TraceOutput::default();
    let mut builder = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(DiagnosticsOptions::default().with_enabled(false));
    if broken {
        builder = builder.exception_handler(|_| panic!("handler failure"));
    }
    let vertx = builder.build().unwrap();
    let id = async {
        let task = vertx.spawn(async { panic!("sensitive panic payload") }).unwrap();
        let id = task.id();
        assert!(
            matches!(task.await, Err(JoinError::Panic(failure)) if failure.message == "sensitive panic payload")
        );
        assert_eq!(vertx.spawn(async { 42 }).unwrap().await.unwrap(), 42);
        id
    }
    .with_subscriber(logs.dispatch())
    .await;
    vertx.close().await.unwrap();
    let text = logs.text();
    let failures: Vec<_> = text
        .lines()
        .filter(|line| line.contains("framework operation failed"))
        .collect();
    assert_eq!(failures.len(), 1, "{text}");
    assert!(
        !text.contains("sensitive panic payload") && !text.contains("handler failure"),
        "{text}"
    );
    let line = failures[0];
    for expected in [
        "source=Task",
        "errors.rs:",
        "backtrace=",
        "error_kind=\"panic\"",
        "context_id=context#",
        "instance_id=",
        &format!("task_id={id}"),
    ] {
        assert!(line.contains(expected), "{line}");
    }
    assert_eq!(text.contains("exception handler panicked"), broken);
}

#[tokio::test]
async fn handled_failures_do_not_also_log_and_a_panicking_handler_does_not_end_the_subscription() {
    use tracing::instrument::WithSubscriber;
    const CHECK: RequestAddress<u8, u8> = RequestAddress::new("handler-panic");
    let (vertx, mut fallback) = super::support::reporting_vertx();
    let logs = super::support::TraceOutput::default();
    let (tx, mut seen) = mpsc::unbounded_channel();
    async {
        vertx
            .deploy(local(move |ctx| async move {
                ctx.set_exception_handler(move |event| {
                    let error = event.error;
                    tx.send(error.kind()).unwrap();
                    if matches!(error, VertxError::Other(_)) {
                        panic!("broken exception handler");
                    }
                })?;
                ctx.vertx()
                    .event_bus()
                    .consumer(&CHECK)?
                    .register(|message| match *message.body() {
                        0 => Err(VertxError::other("unhandled message")),
                        1 => Err(VertxError::InvalidOptions("handled message".into())),
                        _ => message.reply(42),
                    })?;
                Ok(())
            }))
            .await
            .unwrap();
        let event_bus = vertx.event_bus();
        for value in [0, 1] {
            assert!(matches!(
                event_bus.request(&CHECK, value).await,
                Err(VertxError::ReplyClosed)
            ));
        }
        assert_eq!(event_bus.request(&CHECK, 2).await.unwrap(), 42);
    }
    .with_subscriber(logs.dispatch())
    .await;
    vertx.close().await.unwrap();
    assert_eq!(seen.try_recv().unwrap(), "other");
    assert_eq!(seen.try_recv().unwrap(), "invalid_options");
    assert!(seen.try_recv().is_err());
    assert!(fallback.try_recv().is_err());
    let text = logs.text();
    assert_eq!(
        text.matches("framework operation failed").count(),
        1,
        "{text}"
    );
    assert!(text.contains("source=Message") && !text.contains("unhandled message"));
    assert!(!text.contains("invalid options: handled message"));
}

#[tokio::test]
async fn raw_tokio_tasks_cannot_change_a_context_handler() {
    let (vertx, mut reports) = super::support::reporting_vertx();
    vertx
        .deploy(local(move |_| async move {
            let other = EventLoopContext::try_current()?;
            tokio::task::spawn_local(async move {
                assert!(matches!(
                    other.set_exception_handler(|_| {}),
                    Err(VertxError::ContextMismatch)
                ));
                assert!(matches!(
                    other.clear_exception_handler(),
                    Err(VertxError::ContextMismatch)
                ));
            })
            .await
            .unwrap();
            Ok(())
        }))
        .await
        .unwrap();
    vertx.close().await.unwrap();
    assert!(reports.try_recv().is_err());
}

#[tokio::test]
async fn handler_captures_are_released_at_stop_and_close_even_with_a_retained_context_handle() {
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let (tx, mut dropped) = mpsc::unbounded_channel();
    let deploy_tx = tx.clone();
    let deployment = vertx
        .deploy(local(move |ctx| async move {
            let guard = OnDrop(Some(move || deploy_tx.send("deployment").unwrap()));
            ctx.set_exception_handler(move |_| {
                let _ = &guard;
            })
        }))
        .await
        .unwrap();
    deployment.stop().await.unwrap();
    assert_eq!(dropped.try_recv().unwrap(), "deployment");
    let context_handle = vertx.new_context().unwrap();
    context_handle
        .spawn(async move {
            let ctx = EventLoopContext::try_current().unwrap();
            let guard = OnDrop(Some(move || tx.send("context").unwrap()));
            let captured = ctx.handle();
            ctx.set_exception_handler(move |_| {
                let _ = (&guard, &captured);
            })
            .unwrap();
        })
        .unwrap()
        .await
        .unwrap();
    assert!(dropped.try_recv().is_err());
    vertx.close().await.unwrap();
    assert_eq!(dropped.try_recv().unwrap(), "context");
    assert!(context_handle.is_stopping());
}

#[tokio::test]
async fn destructor_panics_do_not_mask_lifecycle_errors_or_prevent_shutdown() {
    let guard = OnDrop(Some(|| panic!("instance drop")));
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .exception_handler(move |_| {
            let _ = &guard;
        })
        .build()
        .unwrap();
    let result = vertx
        .deploy(local(move |ctx| async move {
            let guard = OnDrop(Some(|| panic!("context drop")));
            ctx.set_exception_handler(move |_| {
                let _ = &guard;
            })?;
            Err(VertxError::deployment_start_failed("broken"))
        }))
        .await;
    assert!(
        matches!(result, Err(VertxError::LifecycleFailed { cause, cleanup })
        if matches!(*cause, VertxError::DeploymentStartFailed(_)) &&
        matches!(&cleanup[..], [VertxError::Panic(failure)] if failure.message == "context drop"))
    );
    assert!(
        matches!(vertx.close().await, Err(VertxError::CleanupFailed(failures))
        if matches!(&failures[..], [VertxError::Panic(failure)] if failure.message == "instance drop"))
    );
}

#[rstest]
#[case::worker(true)]
#[case::local(false)]
#[tokio::test]
async fn message_failures_are_isolated_and_reported_once(#[case] on_worker: bool) {
    let (vertx, mut fallback) = super::support::reporting_vertx();
    let (tx, mut events) = mpsc::unbounded_channel();
    const ASK: RequestAddress<u32, u32> = RequestAddress::new("fault");
    macro_rules! register {
        ($ctx:expr) => {{
            $ctx.set_exception_handler(move |event| {
                assert_eq!(event.source, ErrorSource::Message);
                tx.send((event.execution_info.unwrap(), event.error.clone()))
                    .unwrap();
            })?;
            $ctx.vertx()
                .event_bus()
                .consumer(&ASK)?
                .register(|message| match *message.body() {
                    0 => Err(VertxError::other("handler")),
                    1 => panic!("panic in handler"),
                    _ => message.reply(42),
                })?;
            Ok(())
        }};
    }
    let d = if on_worker {
        vertx
            .deploy_worker(worker(move |ctx| async move { register!(ctx) }))
            .await
    } else {
        vertx
            .deploy(local(move |ctx| async move { register!(ctx) }))
            .await
    }
    .unwrap();
    for n in 0..2 {
        assert!(matches!(
            vertx.event_bus().request(&ASK, n).await,
            Err(VertxError::ReplyClosed)
        ));
        let (info, error) = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(info.deployment_id, Some(d.id()));
        assert!(error.trace().unwrap().location.contains("errors.rs:"));
        assert_eq!(error.kind(), if n == 0 { "other" } else { "panic" });
    }
    assert_eq!(vertx.event_bus().request(&ASK, 2).await.unwrap(), 42);
    vertx.close().await.unwrap();
    assert!(events.try_recv().is_err());
    assert!(fallback.try_recv().is_err());
}

#[tokio::test]
async fn abort_reports_a_message_destructor_panic_through_the_subscription() {
    let (vertx, mut received) = super::support::reporting_vertx();
    const DROP_PANIC: MessageAddress<()> = MessageAddress::new("drop-panic");
    let event_bus = vertx.event_bus();

    let (entered, mut started) = mpsc::unbounded_channel();
    let task = call_on_context(&vertx, move |ctx| {
        let consumer = ctx
            .vertx()
            .event_bus()
            .consumer(&DROP_PANIC)?
            .max_concurrency(1);
        consumer.register(move |_| {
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
    event_bus.send(&DROP_PANIC, ()).await.unwrap();
    started.recv().await.unwrap();
    event_bus.send(&DROP_PANIC, ()).await.unwrap();
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!(snapshot.queued_messages, 1);
    assert_eq!(snapshot.active_message_handlers, 1);
    vertx.close().await.unwrap();
    assert_eq!(vertx.diagnostics_snapshot().active_message_handlers, 0);
    assert!(matches!(
        task.wait_closed().await,
        Err(VertxError::TaskCancelled)
    ));
    assert!(
        matches!(received.try_recv(), Ok((_, VertxError::Panic(failure))) if failure.message == "message destructor failed")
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
async fn lifecycle_keeps_start_stop_and_drop_errors_and_source(vertx: Vertx) {
    struct Broken;
    impl Drop for Broken {
        fn drop(&mut self) {
            panic!("drop failure");
        }
    }
    impl Verticle for Broken {
        async fn start(&mut self, _ctx: &vertx_rs::EventLoopContext) -> Result<()> {
            Err(VertxError::deployment_start_failed("start failure"))
        }
        async fn stop(&mut self, _ctx: &vertx_rs::StopContext) -> Result<()> {
            Err(VertxError::other("stop failure"))
        }
    }
    let error = vertx.deploy(Broken).await.unwrap_err();
    assert!(
        std::error::Error::source(&error)
            .unwrap()
            .to_string()
            .contains("start failure")
    );
    let VertxError::LifecycleFailed { cause, cleanup } = error else {
        panic!("missing lifecycle errors")
    };
    assert!(matches!(*cause, VertxError::DeploymentStartFailed(_)));
    assert!(
        matches!(&cleanup[..], [VertxError::Other(s), VertxError::Panic(p)] if s.message == "stop failure" && p.message == "drop failure")
    );
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn cancelled_child_fails_one_message_and_keeps_subscription_alive() {
    let (vertx, mut errors) = super::support::reporting_vertx();
    const CHECK: RequestAddress<bool, u32> = RequestAddress::new("child-cancellation");

    vertx
        .deploy(local(|ctx| async move {
            let context_handle = ctx.handle();
            ctx.vertx()
                .event_bus()
                .consumer(&CHECK)?
                .register(move |request| {
                    let context_handle = context_handle.clone();
                    async move {
                        if *request.body() {
                            let child = context_handle.spawn(std::future::pending::<()>())?;
                            child.abort();
                            child.await?;
                        }
                        request.reply(42)
                    }
                })?;
            Ok(())
        }))
        .await
        .unwrap();
    let event_bus = vertx.event_bus();
    assert!(matches!(
        event_bus.request(&CHECK, true).await,
        Err(VertxError::ReplyClosed)
    ));
    let error = tokio::time::timeout(Duration::from_secs(3), errors.recv())
        .await
        .unwrap();
    assert!(matches!(
        error.map(|(_, error)| error),
        Some(VertxError::TaskCancelled)
    ));
    assert_eq!(event_bus.request(&CHECK, false).await.unwrap(), 42);
    assert_eq!(vertx.diagnostics_snapshot().active_consumers, 1);
    vertx.close().await.unwrap();
    assert!(errors.try_recv().is_err());
}

#[test]
fn io_errors_keep_their_cause_after_cloning() {
    let original = std::io::Error::from(std::io::ErrorKind::UnexpectedEof);
    let line = line!() + 1;
    let cloned = VertxError::from(original).clone();
    assert!(
        cloned
            .trace()
            .unwrap()
            .location
            .starts_with(&format!("{}:{line}:", file!()))
    );
    let cause = std::error::Error::source(&cloned).unwrap();
    assert_eq!(
        cause.downcast_ref::<std::io::Error>().unwrap().kind(),
        std::io::ErrorKind::UnexpectedEof
    );
}

#[tokio::test]
async fn startup_and_cleanup_report_each_phase_once_for_same_named_services() -> Result<()> {
    use vertx_rs::StopContext;
    use vertx_rs::diagnostics::ErrorPhase;
    struct Broken;
    impl Verticle for Broken {
        async fn start(&mut self, _: &EventLoopContext) -> Result<()> {
            Err(VertxError::other("start"))
        }
        async fn stop(&mut self, _: &StopContext) -> Result<()> {
            Err(VertxError::other("stop"))
        }
    }
    let (send, mut events) = tokio::sync::mpsc::unbounded_channel();
    let vertx = Vertx::builder()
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
        let result = vertx
            .deployment_builder()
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
    vertx.close().await?;
    assert!(events.try_recv().is_err());
    Ok(())
}
