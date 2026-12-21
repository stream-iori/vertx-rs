use super::support::{call_on_context, local};
use std::future::pending;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Semaphore, mpsc};
use vertx_rs::diagnostics::CloseStage;
use vertx_rs::net::{TcpConnection, TcpServer, TcpServerOptions};
use vertx_rs::runtime::ShutdownOptions;
use vertx_rs::{Vertx, VertxError};

#[path = "../shared/tcp_server.rs"]
mod fixture;
use fixture::{DEADLINE, GRACE, ephemeral, instance, options, start};

async fn pending_server(vertx: &Vertx) -> (TcpServer, TcpStream) {
    let entered = Arc::new(Semaphore::new(0));
    let signal = entered.clone();
    let server = vertx
        .serve_tcp_with_options(ephemeral(), options(1), async move |_| {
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
    let vertx = instance();
    let entered = Arc::new(Semaphore::new(0));
    let stopping = Arc::new(Semaphore::new(0));
    let (_, first) = start(&vertx, ephemeral(), options(2), {
        let entered = entered.clone();
        let stopping = stopping.clone();
        move || {
            async move |mut connection: TcpConnection<'_>| {
                entered.add_permits(1);
                connection.wait_for_stop_signal().await;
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
    let (_, second) = start(&vertx, addr, options(2), || {
        async |mut connection: TcpConnection<'_>| {
            connection.write_u8(99).await.unwrap();
            Ok(())
        }
    })
    .await
    .unwrap();

    let services = [first.clone(), first.clone()];
    vertx.begin_close_with_drain(&services, GRACE).unwrap();
    let drained = vertx.wait_closed();
    assert_eq!(
        vertx.diagnostics_snapshot().close_stage,
        CloseStage::Draining
    );
    assert!(!vertx.is_work_admission_closed());
    vertx.begin_close().unwrap();
    vertx
        .begin_close_with_drain(std::slice::from_ref(&second), Duration::ZERO)
        .unwrap();
    tokio::time::timeout(DEADLINE, stopping.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    vertx.begin_close().unwrap();
    let closing = vertx.wait_closed();
    tokio::pin!(closing);
    assert!(futures::poll!(&mut closing).is_pending());

    assert!(matches!(
        vertx.deploy(local(|_| async { Ok(()) })).await,
        Err(VertxError::VertxDraining)
    ));
    let opts = TcpServerOptions::default();
    assert!(matches!(
        vertx
            .serve_tcp_with_options(ephemeral(), opts, async |_| Ok(()))
            .await,
        Err(VertxError::VertxDraining)
    ));
    let local_startup = call_on_context(&vertx, |ctx| {
        let listen = ctx.listen_tcp(ephemeral());
        ctx.spawn(async move {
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
    first.wait_closed().await.unwrap();
    second.wait_closed().await.unwrap();
    assert!(vertx.is_work_admission_closed());
    assert_eq!(vertx.diagnostics_snapshot().close_stage, CloseStage::Closed);
}

#[tokio::test]
async fn explicit_empty_drain_request_ignores_grace_and_closes_immediately() {
    let vertx = instance();
    vertx.begin_close_with_drain(&[], Duration::MAX).unwrap();
    let closing = vertx.wait_closed();
    assert!(vertx.is_work_admission_closed());
    closing.await.unwrap();
}

#[tokio::test]
async fn invalid_instance_drain_leaves_all_services_running() {
    let vertx = instance();
    let other = instance();
    let (_, server) = start(&vertx, ephemeral(), options(1), || {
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
        vertx
            .close_with_drain(std::slice::from_ref(&foreign), Duration::ZERO)
            .await,
        Err(VertxError::InvalidOptions(_))
    ));
    assert!(matches!(
        vertx
            .close_with_drain(&[server.clone(), foreign], GRACE)
            .await,
        Err(VertxError::InvalidOptions(_))
    ));
    assert!(matches!(
        vertx
            .close_with_drain(std::slice::from_ref(&server), Duration::MAX)
            .await,
        Err(VertxError::InvalidOptions(_))
    ));
    assert_eq!(
        vertx.diagnostics_snapshot().close_stage,
        CloseStage::Running
    );
    let mut client = TcpStream::connect(server.local_addr()).await.unwrap();
    assert_eq!(
        tokio::time::timeout(DEADLINE, client.read_u8())
            .await
            .unwrap()
            .unwrap(),
        42
    );
    vertx.close().await.unwrap();
    other.close().await.unwrap();
}

#[tokio::test]
async fn instance_drain_deadline_cancels_connections_and_records_timeout_after_cleanup() {
    struct OnDrop(Arc<AtomicBool>);
    impl Drop for OnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let vertx = instance();
    let entered = Arc::new(Semaphore::new(0));
    let dropped = Arc::new(AtomicBool::new(false));
    let (_, server) = start(&vertx, ephemeral(), options(1), {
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
    vertx
        .begin_close_with_drain(std::slice::from_ref(&server), grace)
        .unwrap();
    for _ in 0..2 {
        assert!(
            matches!(tokio::time::timeout(DEADLINE, vertx.wait_closed()).await.unwrap(),
            Err(VertxError::CleanupFailed(errors)) if matches!(errors.as_slice(),
                [VertxError::TcpDrainTimeout { addr: bound, grace: actual, .. }]
                    if *bound == addr && *actual == grace))
        );
    }
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(vertx.diagnostics_snapshot().active_tasks, 0);
    assert!(
        vertx
            .diagnostics_snapshot()
            .active_thread_operations
            .is_empty()
    );
    assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
    drop(std::net::TcpListener::bind(addr).unwrap());
    assert!(matches!(
        server.wait_closed().await,
        Err(VertxError::TcpDrainTimeout { addr: bound, grace: actual, .. })
            if bound == addr && actual == grace
    ));
}

#[tokio::test]
async fn tcp_drain_deadline_uses_the_service_clock() {
    let vertx = instance();
    let (server, mut client) = pending_server(&vertx).await;
    let grace = Duration::from_millis(20);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(3600)).await;
    server.begin_close(grace).unwrap();
    let shutdown = server.wait_closed();
    tokio::time::resume();
    let result = tokio::time::timeout(DEADLINE, shutdown).await;
    assert!(matches!(
        result.unwrap(),
        Err(VertxError::TcpDrainTimeout { grace: actual, .. }) if actual == grace
    ));
    assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
    vertx.close().await.unwrap();
}

#[rstest::rstest]
#[case::server_first(Duration::from_millis(30), GRACE)]
#[case::instance_shorter(GRACE, Duration::from_millis(30))]
#[tokio::test]
async fn overlapping_tcp_drains_record_the_earliest_deadline_once(
    #[case] service_grace: Duration,
    #[case] instance_grace: Duration,
) {
    let vertx = Vertx::builder()
        .event_loop_threads(2)
        .worker_threads(1)
        .shutdown_options(ShutdownOptions::default().with_task_drain_timeout(Duration::ZERO))
        .build()
        .unwrap();
    let (server, mut client) = pending_server(&vertx).await;
    server.begin_close(service_grace).unwrap();
    vertx
        .begin_close_with_drain(&[server.clone(), server.clone()], instance_grace)
        .unwrap();
    let closing = vertx.wait_closed();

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
        server.wait_closed().await,
        Err(VertxError::TcpDrainTimeout { task_id: id, addr: bound, grace })
            if id == *task_id && bound == addr && grace == expected
    ));
    assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
}

#[tokio::test]
async fn oversized_connection_limit_is_rejected_before_binding() {
    let vertx = instance();
    let occupied = std::net::TcpListener::bind(ephemeral()).unwrap();
    let result = start(
        &vertx,
        occupied.local_addr().unwrap(),
        options(Semaphore::MAX_PERMITS + 1),
        || async |_: TcpConnection<'_>| Ok(()),
    )
    .await;
    assert!(matches!(result, Err(VertxError::InvalidOptions(_))));
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn one_capacity_budget_covers_all_registrations_and_replacement() {
    let (vertx, mut failures) = super::support::reporting_vertx();
    let (entered, mut connections) = mpsc::unbounded_channel();

    let release = Arc::new(Semaphore::new(0));
    let first_options = options(1);
    let (_, first) = start(&vertx, ephemeral(), first_options, {
        let entered = entered.clone();
        let release = release.clone();
        move || {
            let local = Rc::new(());
            async move |connection: TcpConnection<'_>| {
                let _local = &local;
                entered.send(1).unwrap();
                connection.wait_for_stop_signal().await;
                release.acquire().await.unwrap().forget();
                Err(VertxError::other("first connection failed"))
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

    let mut closing = std::pin::pin!(first.close(GRACE));
    std::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(closing.as_mut(), cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;

    let conflict = start(&vertx, addr, options(2), || {
        async |_: TcpConnection<'_>| Ok(())
    })
    .await;
    assert!(matches!(conflict, Err(VertxError::InvalidOptions(_))));
    let (info, rejected) = failures.try_recv().unwrap();
    assert!(info.deployment_id.is_some());
    assert!(matches!(rejected, VertxError::InvalidOptions(_)));
    let second_options = options(1);

    let (_, second) = start(&vertx, addr, second_options, {
        let entered = entered.clone();
        move || {
            async move |mut connection: TcpConnection<'_>| {
                entered.send(2).unwrap();
                connection.write_u8(42).await.unwrap();
                Err(VertxError::other("second connection failed"))
            }
        }
    })
    .await
    .unwrap();
    let third_options = options(1);
    let (_, third) = start(&vertx, addr, third_options, move || {
        async move |mut connection: TcpConnection<'_>| {
            entered.send(3).unwrap();
            connection.write_u8(42).await.unwrap();
            Err(VertxError::other("third connection failed"))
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
    let mut reports = reports.map(|(info, error)| {
        assert!(info.deployment_id.is_some());
        match error {
            VertxError::Other(s) if s.message == "first connection failed" => 1,
            VertxError::Other(s) if s.message == "second connection failed" => 2,
            VertxError::Other(s) if s.message == "third connection failed" => 3,
            other => panic!("{other:?}"),
        }
    });
    reports.sort_unstable();
    assert_eq!(reports, [1, serving]);

    drop(client);
    tokio::try_join!(second.close(GRACE), third.close(GRACE)).unwrap();
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn connection_panic_is_reported_to_its_service_and_later_connections_continue() {
    let (vertx, mut failures) = super::support::reporting_vertx();
    let opts = options(1);

    let (deployment, server) = start(&vertx, ephemeral(), opts, || {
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
    let (info, error) = tokio::time::timeout(DEADLINE, failures.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(info.deployment_id, Some(deployment.id()));
    assert!(matches!(error, VertxError::Panic(_)));

    let mut healthy = TcpStream::connect(addr).await.unwrap();
    healthy.write_u8(21).await.unwrap();
    assert_eq!(
        tokio::time::timeout(DEADLINE, healthy.read_u8())
            .await
            .unwrap()
            .unwrap(),
        42
    );
    server.close(GRACE).await.unwrap();
    server.wait_closed().await.unwrap();
    assert!(matches!(
        failures.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn tcp_bind_error_is_returned_to_the_caller_without_reporting() {
    let (vertx, mut failures) = super::support::reporting_vertx();
    let occupied = std::net::TcpListener::bind(ephemeral()).unwrap();
    let addr = occupied.local_addr().unwrap();
    let opts = options(1);

    let result = vertx
        .serve_tcp_with_options(addr, opts, async |_: TcpConnection<'_>| Ok(()))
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
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn external_server_runs_a_local_connection_future_and_closes_with_vertx() {
    let vertx = instance();
    let started = vertx.serve_tcp_with_options(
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

    vertx.close().await.unwrap();
    server.wait_closed().await.unwrap();
    drop(std::net::TcpListener::bind(addr).unwrap());
}

#[tokio::test]
async fn batch_services_share_zero_port_and_keep_serving_after_one_stops() {
    let vertx = instance();
    let group = vertx
        .deployment_builder()
        .deploy_many(2, |index| {
            local(move |ctx| async move {
                ctx.serve_tcp(ephemeral(), async move |mut connection| {
                    connection.write_u8(index as u8).await?;
                    Ok(())
                })
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    let [addr]: [_; 1] = group.tcp_addrs().unwrap().try_into().unwrap();
    assert_ne!(addr.port(), 0);
    group.members()[0].stop().await.unwrap();
    let mut client = TcpStream::connect(addr).await.unwrap();
    assert_eq!(
        tokio::time::timeout(DEADLINE, client.read_u8())
            .await
            .unwrap()
            .unwrap(),
        1
    );
    group.stop().await.unwrap();
    assert!(group.tcp_addrs().unwrap().is_empty());
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn incompatible_zero_port_limits_roll_back_the_batch() {
    let vertx = instance();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let result = vertx
        .deployment_builder()
        .deploy_many(2, move |index| {
            let tx = tx.clone();
            local(move |ctx| async move {
                let server = ctx
                    .serve_tcp_with_options(ephemeral(), options(index + 1), async |_| Ok(()))
                    .await?;
                tx.send(server.local_addr()).unwrap();
                Ok(())
            })
        })
        .await;
    assert!(
        matches!(result, Err(VertxError::BatchDeploymentFailed { cause, .. }) if matches!(*cause, VertxError::InvalidOptions(_)))
    );
    let addr = rx.try_recv().unwrap();
    drop(std::net::TcpListener::bind(addr).unwrap());
    vertx.close().await.unwrap();
}
