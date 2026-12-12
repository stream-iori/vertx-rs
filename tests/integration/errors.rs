//! Error events, panic isolation and retained cleanup failures.

use super::support::{call_on_context, local, runtime, worker};
use rstest::rstest;
use std::time::Duration;
use tokio::sync::mpsc;
use vertx_rs::{
    Result, Verticle, VertxError, VertxRuntime, eventbus::MessageAddress, eventbus::RequestAddress,
};

struct OnDrop<F: FnOnce()>(Option<F>);

impl<F: FnOnce()> Drop for OnDrop<F> {
    fn drop(&mut self) {
        self.0.take().unwrap()();
    }
}

#[tokio::test]
async fn bounded_errors_never_block_or_consume_user_results() {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .error_capacity(1)
        .build()
        .unwrap();
    let vx = runtime.vertx();
    let mut events = runtime.take_error_events().unwrap();
    assert!(runtime.take_error_events().is_none());
    assert_eq!(
        vx.spawn(async { Err::<(), _>("business") })
            .unwrap()
            .await
            .unwrap(),
        Err("business")
    );
    assert_eq!(
        vx.spawn_blocking(|| Err::<(), _>("business"))
            .unwrap()
            .await
            .unwrap(),
        Err("business")
    );
    assert!(events.try_recv().is_err());
    let task = vx.spawn(async { panic!("first") }).unwrap();
    let id = task.id();
    assert!(task.await.unwrap_err().is_panic());
    assert!(
        vx.spawn(async { panic!("overflow") })
            .unwrap()
            .await
            .unwrap_err()
            .is_panic()
    );
    assert_eq!(vx.diagnostics().dropped_error_events, 1);
    let first = events.recv().await.unwrap();
    assert_eq!(first.task_id, Some(id));
    assert_eq!(first.source, vertx_rs::diagnostics::ErrorSource::Task);
    assert!(
        vx.spawn_blocking(|| panic!("worker"))
            .unwrap()
            .await
            .unwrap_err()
            .is_panic()
    );
    runtime.close().await.unwrap();
    assert_eq!(
        events.recv().await.unwrap().source,
        vertx_rs::diagnostics::ErrorSource::Blocking
    );
    assert!(events.recv().await.is_none());
}

#[tokio::test]
async fn disabled_error_stream_keeps_the_join_failure() {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .error_capacity(0)
        .build()
        .unwrap();
    assert!(runtime.take_error_events().is_none());
    assert!(
        runtime
            .vertx()
            .spawn(async { panic!("observed") })
            .unwrap()
            .await
            .unwrap_err()
            .is_panic()
    );
    assert_eq!(runtime.vertx().diagnostics().dropped_error_events, 0);
    runtime.close().await.unwrap();
}

#[rstest]
#[case::worker(true)]
#[case::local(false)]
#[tokio::test]
async fn message_failures_are_isolated_and_reported_once(
    runtime: VertxRuntime,
    #[case] on_worker: bool,
) {
    const ASK: RequestAddress<u32, u32> = RequestAddress::new("fault");
    let vx = runtime.vertx();
    let mut events = runtime.take_error_events().unwrap();
    macro_rules! register {
        ($ctx:expr) => {{
            $ctx.request_consumer(&ASK)?
                .handler(|msg| match *msg.body() {
                    0 => Err(VertxError::Other("handler".into())),
                    1 => panic!("panic in handler"),
                    _ => msg.reply(42),
                })?;
            Ok(())
        }};
    }
    let d = if on_worker {
        vx.deploy_worker(worker(|ctx| async move { register!(ctx) }))
            .await
    } else {
        vx.deploy_fn(async |ctx| register!(ctx)).await
    }
    .unwrap();
    for n in 0..2 {
        assert!(matches!(
            vx.event_bus().request(&ASK, n).await,
            Err(VertxError::ReplyClosed)
        ));
        let event = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(event.source, vertx_rs::diagnostics::ErrorSource::Message);
        assert_eq!(event.deployment_id, Some(d.id()));
        assert_eq!(event.error.kind(), if n == 0 { "other" } else { "panic" });
    }
    assert_eq!(vx.event_bus().request(&ASK, 2).await.unwrap(), 42);
    runtime.close().await.unwrap();
    assert!(events.recv().await.is_none());
}

#[rstest]
#[tokio::test]
async fn abort_reports_a_message_destructor_panic_through_the_subscription(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const DROP_PANIC: MessageAddress<()> = MessageAddress::new("drop-panic");
    let bus = vx.event_bus();
    let mut received = runtime.take_error_events().unwrap();

    let (entered, mut started) = mpsc::unbounded_channel();
    let task = call_on_context(vx, move |vertx| {
        let consumer = vertx.consumer(&DROP_PANIC)?;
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
        matches!(received.try_recv(), Ok(vertx_rs::diagnostics::ErrorEvent{error:VertxError::Panic(message),..}) if message == "message destructor failed")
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
async fn lifecycle_keeps_start_stop_and_drop_errors_and_source(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    struct Broken;
    impl Drop for Broken {
        fn drop(&mut self) {
            panic!("drop failure");
        }
    }
    impl Verticle for Broken {
        async fn start(&mut self, _vertx: &vertx_rs::LocalContext) -> Result<()> {
            Err(VertxError::StartFailed("start failure".into()))
        }
        async fn stop(&mut self, _vertx: &vertx_rs::StopContext) -> Result<()> {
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
    let mut errors = runtime.take_error_events().unwrap();

    let vx = runtime.vertx();
    vx.deploy(local(|vertx| async move {
        vertx.request_consumer(&CHECK)?.handler(move |request| {
            let services = vertx.scope();
            async move {
                if *request.body() {
                    let child = services.spawn(std::future::pending::<()>())?;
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
    let bus = vx.event_bus();
    assert!(matches!(
        bus.request(&CHECK, true).await,
        Err(VertxError::ReplyClosed)
    ));
    let error = tokio::time::timeout(Duration::from_secs(3), errors.recv())
        .await
        .unwrap();
    assert!(matches!(
        error.map(|e| e.error),
        Some(VertxError::TaskCancelled)
    ));
    assert_eq!(bus.request(&CHECK, false).await.unwrap(), 42);
    assert_eq!(vx.diagnostics().active_consumers, 1);
    runtime.close().await.unwrap();
    assert!(errors.try_recv().is_err());
}

#[test]
fn io_errors_keep_their_cause_after_cloning() {
    let original = std::io::Error::from(std::io::ErrorKind::UnexpectedEof);
    let cloned = VertxError::from(original).clone();
    let cause = std::error::Error::source(&cloned).unwrap();
    assert_eq!(
        cause.downcast_ref::<std::io::Error>().unwrap().kind(),
        std::io::ErrorKind::UnexpectedEof
    );
}
