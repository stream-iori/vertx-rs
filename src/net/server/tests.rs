use super::{Context, Instant, TcpConnection, TcpServerOptions, VertxError};
use std::future::pending;
use std::net::Ipv4Addr;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::mpsc;

#[tokio::test]
async fn service_applies_a_shorter_instance_deadline_on_its_own_loop() {
    let runtime = crate::VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let (events, mut connection) = mpsc::unbounded_channel();
    let server = vertx
        .serve_tcp_with_options(
            (Ipv4Addr::LOCALHOST, 0).into(),
            TcpServerOptions::default(),
            async move |socket: TcpConnection<'_>| {
                events.send(()).unwrap();
                socket.wait_for_stop_signal().await;
                events.send(()).unwrap();
                pending().await
            },
        )
        .await
        .unwrap();
    let _client = TcpStream::connect(server.local_addr()).await.unwrap();
    let limit = Duration::from_secs(2);
    tokio::time::timeout(limit, connection.recv())
        .await
        .unwrap()
        .unwrap();
    server.begin_close(Duration::from_secs(30)).unwrap();
    tokio::time::timeout(limit, connection.recv())
        .await
        .unwrap()
        .unwrap();

    // Deliver the instance deadline without running its coordinator.
    let grace = Duration::from_millis(20);
    server.request_instance_drain(Instant::now() + grace, grace);
    assert!(matches!(
        tokio::time::timeout(limit, server.wait_closed()).await.unwrap(),
        Err(VertxError::TcpDrainTimeout { grace: actual, .. }) if actual == grace
    ));
    runtime.close().await.unwrap();
}

#[test]
fn drain_timeout_is_published_once_alongside_the_original_accept_error() {
    let addr = (Ipv4Addr::LOCALHOST, 8080).into();
    let control = super::Control::new(crate::ContextId(1), addr, 1);
    control.begin_close(Duration::ZERO).unwrap();
    control.expire_drain();
    control.expire_drain();
    assert!(control.force.is_cancelled());
    assert!(control.done.borrow().is_none());

    control.finish(Err(VertxError::TcpIo {
        operation: "accept",
        addr,
        kind: std::io::ErrorKind::Other,
        source: std::io::Error::other("accept failed").into(),
    }));
    assert!(matches!(control.done.borrow().as_ref(),
        Some(Err(VertxError::LifecycleFailed { cause, cleanup }))
        if matches!(cause.as_ref(), VertxError::TcpIo { operation: "accept", .. })
            && matches!(cleanup.as_slice(), [VertxError::TcpDrainTimeout { task_id, .. }]
                if *task_id == control.task_id)
    ));
}

#[tokio::test]
async fn terminal_accept_failure_is_reported_and_retained_after_listener_cleanup() {
    let (tx, mut errors) = mpsc::unbounded_channel();
    let runtime = crate::VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .exception_handler(move |event| {
            let error = event.error;
            let _ = tx.send(error.clone());
        })
        .build()
        .unwrap();
    let vertx = runtime.vertx();
    let options = TcpServerOptions::default();

    let server = vertx
        .spawn(async move {
            let ctx = Context::current().unwrap();
            let server = ctx
                .serve_tcp((Ipv4Addr::LOCALHOST, 0).into(), options, async |_| Ok(()))
                .await?;
            // Set the failure in the same poll, before the queued accept task runs.
            ctx.tcp_listeners().fail_first_accept(server.local_addr());
            Ok::<_, VertxError>(server)
        })
        .unwrap()
        .await
        .unwrap()
        .unwrap();
    let addr = server.local_addr();
    let deadline = Duration::from_secs(2);
    assert!(
        matches!(tokio::time::timeout(deadline, server.wait_closed()).await.unwrap(),
        Err(VertxError::TcpIo { operation: "accept", addr: failed_addr, .. }) if failed_addr == addr)
    );
    assert!(
        matches!(tokio::time::timeout(deadline, errors.recv()).await.unwrap(),
        Some(VertxError::TcpIo { operation: "accept", addr: failed_addr, .. }) if failed_addr == addr)
    );
    drop(std::net::TcpListener::bind(addr).unwrap());
    let closing = runtime.close_with_drain(&[server.clone(), server], deadline);
    assert!(
        matches!(closing.await, Err(VertxError::CleanupFailed(failures))
        if matches!(failures.as_slice(), [VertxError::TcpIo { operation: "accept", addr: failed_addr, .. }] if *failed_addr == addr))
    );
    assert!(matches!(
        errors.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    ));
}

#[test]
fn poisoned_completion_still_publishes_the_drain_timeout() {
    let addr = (Ipv4Addr::LOCALHOST, 8080).into();
    let control = super::Control::new(crate::ContextId(1), addr, 1);
    control.begin_close(Duration::ZERO).unwrap();
    crate::error::poison(&control.completion);
    control.expire_drain();
    control.finish(Ok(()));
    assert!(control.force.is_cancelled());
    assert!(matches!(control.done.borrow().as_ref(),
        Some(Err(VertxError::LifecycleFailed { cause, cleanup }))
        if matches!(cause.as_ref(), VertxError::TcpDrainTimeout { .. })
            && matches!(cleanup.as_slice(), [VertxError::LockPoisoned { component: "tcp_server_completion" }])
    ));
}
