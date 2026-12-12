use super::support::{call_on_context, local};
use std::future::pending;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Semaphore, mpsc};
use vertx_rs::{
    Vertx, VertxError, VertxRuntime, diagnostics::CloseStage, net::TcpConnection, net::TcpServer,
    net::TcpServerOptions, runtime::ShutdownOptions,
};

#[path = "../shared/tcp_server.rs"]
mod fixture;
use fixture::{DEADLINE, GRACE, ephemeral, instance, options, start};

async fn pending_server(vx: &Vertx) -> (TcpServer, TcpStream) {
    let entered = Arc::new(Semaphore::new(0));
    let signal = entered.clone();
    let server = vx
        .serve_tcp_with(ephemeral(), options(1), async move |_| {
            signal.add_permits(1);
            pending().await
        })
        .await
        .unwrap();
    let client = TcpStream::connect(server.local_addr()).await.unwrap();
    tokio::time::timeout(DEADLINE, entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    (server, client)
}

#[tokio::test]
async fn instance_drains_only_the_selected_service_on_a_shared_port() {
    let runtime = instance();
    let vx = runtime.vertx();
    let entered = Arc::new(Semaphore::new(0));
    let stopping = Arc::new(Semaphore::new(0));
    let (_, first) = start(vx, ephemeral(), options(2), {
        let entered = entered.clone();
        let stopping = stopping.clone();
        move || {
            async move |mut connection: TcpConnection<'_>| {
                entered.add_permits(1);
                connection.stopping().await;
                stopping.add_permits(1);
                let value = connection.read_u8().await.unwrap();
                connection.write_u8(value).await.unwrap();
                Ok(())
            }
        }
    })
    .await
    .unwrap();
    let addr = first.local_addr();
    let mut in_flight = TcpStream::connect(addr).await.unwrap();
    tokio::time::timeout(DEADLINE, entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let (_, second) = start(vx, addr, options(2), || {
        async |mut connection: TcpConnection<'_>| {
            connection.write_u8(99).await.unwrap();
            Ok(())
        }
    })
    .await
    .unwrap();

    let services = [first.clone(), first.clone()];
    runtime.request_close_with_drain(&services, GRACE).unwrap();
    let drained = runtime.closed();
    assert_eq!(vx.diagnostics().close_stage, CloseStage::Draining);
    assert!(!vx.is_admission_closed());
    runtime.request_close().unwrap();
    runtime
        .request_close_with_drain(std::slice::from_ref(&second), Duration::ZERO)
        .unwrap();
    tokio::time::timeout(DEADLINE, stopping.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    runtime.request_close().unwrap();
    let closing = runtime.closed();
    tokio::pin!(closing);
    assert!(futures::poll!(&mut closing).is_pending());

    assert!(matches!(
        vx.deploy(local(|_| async { Ok(()) })).await,
        Err(VertxError::VertxDraining)
    ));
    let opts = TcpServerOptions::default();
    assert!(matches!(
        vx.serve_tcp_with(ephemeral(), opts, async |_| Ok(())).await,
        Err(VertxError::VertxDraining)
    ));
    let local_startup = call_on_context(vx, |vertx| {
        let listen = vertx.listen_tcp(ephemeral());
        vertx.spawn(async move {
            assert!(matches!(listen.await, Err(VertxError::VertxDraining)));
        })
    })
    .await
    .unwrap();
    local_startup.await.unwrap();

    let mut new = TcpStream::connect(addr).await.unwrap();
    assert_eq!(
        tokio::time::timeout(DEADLINE, new.read_u8())
            .await
            .unwrap()
            .unwrap(),
        99
    );
    in_flight.write_u8(42).await.unwrap();
    assert_eq!(
        tokio::time::timeout(DEADLINE, in_flight.read_u8())
            .await
            .unwrap()
            .unwrap(),
        42
    );
    closing.await.unwrap();
    drained.await.unwrap();
    first.closed().await.unwrap();
    second.closed().await.unwrap();
    assert!(vx.is_admission_closed());
    assert_eq!(vx.diagnostics().close_stage, CloseStage::Closed);
}

#[tokio::test]
async fn explicit_empty_drain_request_ignores_grace_and_closes_immediately() {
    let runtime = instance();
    let vx = runtime.vertx();
    runtime
        .request_close_with_drain(&[], Duration::MAX)
        .unwrap();
    let closing = runtime.closed();
    assert!(vx.is_admission_closed());
    closing.await.unwrap();
}

#[tokio::test]
async fn invalid_instance_drain_leaves_all_services_running() {
    let runtime = instance();
    let vx = runtime.vertx();
    let other_runtime = instance();
    let other = other_runtime.vertx().clone();
    let (_, server) = start(vx, ephemeral(), options(1), || {
        async |mut connection: TcpConnection<'_>| {
            connection.write_u8(42).await.unwrap();
            Ok(())
        }
    })
    .await
    .unwrap();
    let (_, foreign) = start(&other, ephemeral(), options(1), || async |_| Ok(()))
        .await
        .unwrap();
    assert!(matches!(
        runtime
            .close_with_drain(std::slice::from_ref(&foreign), Duration::ZERO)
            .await,
        Err(VertxError::InvalidOptions(_))
    ));
    assert!(matches!(
        runtime
            .close_with_drain(&[server.clone(), foreign], GRACE)
            .await,
        Err(VertxError::InvalidOptions(_))
    ));
    assert!(matches!(
        runtime
            .close_with_drain(std::slice::from_ref(&server), Duration::MAX)
            .await,
        Err(VertxError::InvalidOptions(_))
    ));
    assert_eq!(vx.diagnostics().close_stage, CloseStage::Running);
    let mut client = TcpStream::connect(server.local_addr()).await.unwrap();
    assert_eq!(
        tokio::time::timeout(DEADLINE, client.read_u8())
            .await
            .unwrap()
            .unwrap(),
        42
    );
    runtime.close().await.unwrap();
    other_runtime.close().await.unwrap();
}

#[tokio::test]
async fn instance_drain_deadline_cancels_connections_and_records_timeout_after_cleanup() {
    struct OnDrop(Arc<AtomicBool>);
    impl Drop for OnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let runtime = instance();
    let vx = runtime.vertx();
    let entered = Arc::new(Semaphore::new(0));
    let dropped = Arc::new(AtomicBool::new(false));
    let (_, server) = start(vx, ephemeral(), options(1), {
        let entered = entered.clone();
        let dropped = dropped.clone();
        move || {
            async move |_: TcpConnection<'_>| {
                let _probe = OnDrop(dropped.clone());
                entered.add_permits(1);
                pending().await
            }
        }
    })
    .await
    .unwrap();
    let addr = server.local_addr();
    let mut client = TcpStream::connect(addr).await.unwrap();
    tokio::time::timeout(DEADLINE, entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let grace = Duration::from_millis(30);
    runtime
        .request_close_with_drain(std::slice::from_ref(&server), grace)
        .unwrap();
    for _ in 0..2 {
        assert!(
            matches!(tokio::time::timeout(DEADLINE, runtime.closed()).await.unwrap(),
            Err(VertxError::CleanupFailed(errors)) if matches!(errors.as_slice(),
                [VertxError::TcpDrainTimeout { addr: bound, grace: actual, .. }]
                    if *bound == addr && *actual == grace))
        );
    }
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(vx.diagnostics().active_tasks, 0);
    assert!(vx.diagnostics().threads.is_empty());
    assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
    drop(std::net::TcpListener::bind(addr).unwrap());
    assert!(matches!(
        server.closed().await,
        Err(VertxError::TcpDrainTimeout { addr: bound, grace: actual, .. })
            if bound == addr && actual == grace
    ));
}

#[tokio::test]
async fn tcp_drain_deadline_uses_the_service_clock() {
    let runtime = instance();
    let vx = runtime.vertx();
    let (server, mut client) = pending_server(vx).await;
    let grace = Duration::from_millis(20);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(3600)).await;
    server.request_shutdown(grace).unwrap();
    let shutdown = server.closed();
    tokio::time::resume();
    let result = tokio::time::timeout(DEADLINE, shutdown).await;
    assert!(matches!(
        result.unwrap(),
        Err(VertxError::TcpDrainTimeout { grace: actual, .. }) if actual == grace
    ));
    assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
    runtime.close().await.unwrap();
}

#[rstest::rstest]
#[case::server_first(Duration::from_millis(30), GRACE)]
#[case::instance_shorter(GRACE, Duration::from_millis(30))]
#[tokio::test]
async fn overlapping_tcp_drains_record_the_earliest_deadline_once(
    #[case] service_grace: Duration,
    #[case] instance_grace: Duration,
) {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(2)
        .worker_threads(1)
        .shutdown_options(ShutdownOptions {
            task_drain_grace: Duration::ZERO,
        })
        .build()
        .unwrap();
    let vx = runtime.vertx();
    let (server, mut client) = pending_server(vx).await;
    server.request_shutdown(service_grace).unwrap();
    runtime
        .request_close_with_drain(&[server.clone(), server.clone()], instance_grace)
        .unwrap();
    let closing = runtime.closed();

    let close = tokio::time::timeout(DEADLINE, closing).await.unwrap();
    let Err(VertxError::CleanupFailed(errors)) = close else {
        panic!("missing instance drain error: {close:?}");
    };
    let expected = service_grace.min(instance_grace);
    let addr = server.local_addr();
    let [
        VertxError::TcpDrainTimeout {
            task_id,
            addr: bound,
            grace,
        },
    ] = errors.as_slice()
    else {
        panic!("expected one timeout for the selected service: {errors:?}");
    };
    assert_eq!((*bound, *grace), (addr, expected));
    assert!(matches!(
        server.closed().await,
        Err(VertxError::TcpDrainTimeout { task_id: id, addr: bound, grace })
            if id == *task_id && bound == addr && grace == expected
    ));
    assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
}

#[tokio::test]
async fn oversized_connection_limit_is_rejected_before_binding() {
    let runtime = instance();
    let vx = runtime.vertx();
    let occupied = std::net::TcpListener::bind(ephemeral()).unwrap();
    let result = start(
        vx,
        occupied.local_addr().unwrap(),
        options(Semaphore::MAX_PERMITS + 1),
        || async |_: TcpConnection<'_>| Ok(()),
    )
    .await;
    assert!(matches!(result, Err(VertxError::InvalidOptions(_))));
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn one_capacity_budget_covers_all_registrations_and_replacement() {
    let runtime = instance();
    let vx = runtime.vertx();
    let (entered, mut connections) = mpsc::unbounded_channel();
    let mut failures = runtime.take_error_events().unwrap();

    let release = Arc::new(Semaphore::new(0));
    let first_options = options(1);
    let (_, first) = start(vx, ephemeral(), first_options, {
        let entered = entered.clone();
        let release = release.clone();
        move || {
            let local = Rc::new(());
            async move |connection: TcpConnection<'_>| {
                let _local = &local;
                entered.send(1).unwrap();
                connection.stopping().await;
                release.acquire().await.unwrap().forget();
                Err(VertxError::Other("first connection failed".into()))
            }
        }
    })
    .await
    .unwrap();
    let addr = first.local_addr();
    let client = TcpStream::connect(addr).await.unwrap();
    assert_eq!(
        tokio::time::timeout(DEADLINE, connections.recv())
            .await
            .unwrap(),
        Some(1)
    );

    let mut closing = std::pin::pin!(first.shutdown(GRACE));
    std::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(closing.as_mut(), cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;

    let conflict = start(vx, addr, options(2), || async |_: TcpConnection<'_>| Ok(())).await;
    assert!(matches!(conflict, Err(VertxError::InvalidOptions(_))));
    let rejected = failures.recv().await.unwrap();
    assert_eq!(
        rejected.source,
        vertx_rs::diagnostics::ErrorSource::Lifecycle
    );
    assert!(matches!(rejected.error, VertxError::InvalidOptions(_)));
    let second_options = options(1);

    let (_, second) = start(vx, addr, second_options, {
        let entered = entered.clone();
        move || {
            async move |mut connection: TcpConnection<'_>| {
                entered.send(2).unwrap();
                connection.write_u8(42).await.unwrap();
                Err(VertxError::Other("second connection failed".into()))
            }
        }
    })
    .await
    .unwrap();
    let third_options = options(1);
    let (_, third) = start(vx, addr, third_options, move || {
        async move |mut connection: TcpConnection<'_>| {
            entered.send(3).unwrap();
            connection.write_u8(42).await.unwrap();
            Err(VertxError::Other("third connection failed".into()))
        }
    })
    .await
    .unwrap();
    let mut waiting = TcpStream::connect(addr).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), connections.recv())
            .await
            .is_err()
    );
    release.add_permits(1);
    closing.await.unwrap();
    let serving = tokio::time::timeout(DEADLINE, connections.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(serving, 2 | 3));
    assert_eq!(waiting.read_u8().await.unwrap(), 42);
    let reports = tokio::time::timeout(DEADLINE, async {
        [
            failures.recv().await.unwrap(),
            failures.recv().await.unwrap(),
        ]
    })
    .await
    .unwrap();
    let mut reports = reports.map(|event| {
        assert_eq!(event.source, vertx_rs::diagnostics::ErrorSource::Tcp);
        match event.error {
            VertxError::Other(s) if s == "first connection failed" => 1,
            VertxError::Other(s) if s == "second connection failed" => 2,
            VertxError::Other(s) if s == "third connection failed" => 3,
            other => panic!("{other:?}"),
        }
    });
    reports.sort_unstable();
    assert_eq!(reports, [1, serving]);

    drop(client);
    tokio::try_join!(second.shutdown(GRACE), third.shutdown(GRACE)).unwrap();
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn connection_panic_is_reported_to_its_service_and_later_connections_continue() {
    let runtime = instance();
    let vx = runtime.vertx();
    let mut failures = runtime.take_error_events().unwrap();
    let opts = options(1);

    let (deployment, server) = start(vx, ephemeral(), opts, || {
        async |mut connection: TcpConnection<'_>| {
            let command = connection.read_u8().await.unwrap();
            assert_ne!(command, 0, "connection failed");
            connection.write_u8(command * 2).await.unwrap();
            Ok(())
        }
    })
    .await
    .unwrap();

    let addr = server.local_addr();
    let mut broken = TcpStream::connect(addr).await.unwrap();
    broken.write_u8(0).await.unwrap();
    let event = tokio::time::timeout(DEADLINE, failures.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(event.source, vertx_rs::diagnostics::ErrorSource::Tcp);
    assert_eq!(event.deployment_id, Some(deployment.id()));
    assert!(matches!(event.error, VertxError::Panic(_)));

    let mut healthy = TcpStream::connect(addr).await.unwrap();
    healthy.write_u8(21).await.unwrap();
    assert_eq!(
        tokio::time::timeout(DEADLINE, healthy.read_u8())
            .await
            .unwrap()
            .unwrap(),
        42
    );
    server.shutdown(GRACE).await.unwrap();
    server.closed().await.unwrap();
    assert!(matches!(
        failures.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn tcp_bind_error_is_returned_to_the_caller_without_reporting() {
    let runtime = instance();
    let vx = runtime.vertx();
    let occupied = std::net::TcpListener::bind(ephemeral()).unwrap();
    let addr = occupied.local_addr().unwrap();
    let mut failures = runtime.take_error_events().unwrap();
    let opts = options(1);

    let result = vx
        .serve_tcp_with(addr, opts, async |_: TcpConnection<'_>| Ok(()))
        .await;
    let error = result.as_ref().err().unwrap();
    let system = std::error::Error::source(error)
        .unwrap()
        .downcast_ref::<std::io::Error>()
        .unwrap();
    assert_eq!(system.kind(), std::io::ErrorKind::AddrInUse);
    assert!(system.raw_os_error().is_some());
    assert!(
        matches!(result, Err(VertxError::TcpIo { operation: "bind", addr: actual, kind: std::io::ErrorKind::AddrInUse, .. }) if actual == addr)
    );
    assert!(matches!(
        failures.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn external_server_runs_a_local_connection_future_and_closes_with_vertx() {
    let runtime = instance();
    let vx = runtime.vertx();
    let started = vx.serve_tcp_with(
        ephemeral(),
        options(1),
        async move |mut connection: TcpConnection<'_>| {
            let state = Rc::new(42u8);
            let before = vertx_rs::diagnostics::ExecutionInfo::current().unwrap();
            assert!(before.deployment_id.is_none());
            assert_eq!(connection.read_u8().await.unwrap(), *state);
            assert_eq!(
                vertx_rs::diagnostics::ExecutionInfo::current(),
                Some(before)
            );
            connection.write_u8(*state).await.unwrap();
            Ok(())
        },
    );
    let server = tokio::spawn(started).await.unwrap().unwrap();
    let addr = server.local_addr();
    let mut client = TcpStream::connect(addr).await.unwrap();
    client.write_u8(42).await.unwrap();
    assert_eq!(
        tokio::time::timeout(DEADLINE, client.read_u8())
            .await
            .unwrap()
            .unwrap(),
        42
    );

    runtime.close().await.unwrap();
    server.closed().await.unwrap();
    drop(std::net::TcpListener::bind(addr).unwrap());
}
