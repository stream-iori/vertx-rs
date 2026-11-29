use super::support::{capture, local};
use std::future::pending;
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::ops::AsyncFn;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Semaphore, mpsc, oneshot};
use vertx_rs::{
    CloseStage, Deployment, ExecutionInfo, Result, ShutdownOptions, TcpConnection, TcpServer,
    TcpServerOptions, Vertx, VertxError,
};

const GRACE: Duration = Duration::from_secs(2);
const DEADLINE: Duration = Duration::from_secs(5);

fn ephemeral() -> SocketAddr {
    (Ipv4Addr::LOCALHOST, 0).into()
}

fn options(max: usize) -> TcpServerOptions {
    TcpServerOptions::default().with_max_connections_per_address(NonZeroUsize::new(max).unwrap())
}

fn instance() -> Vertx {
    Vertx::builder()
        .event_loop_threads(2)
        .worker_threads(1)
        .shutdown_options(ShutdownOptions {
            wait_timeout: GRACE,
            task_drain_grace: Duration::from_secs(1),
        })
        .build()
        .unwrap()
}

async fn start<F, H>(
    vx: &Vertx,
    addr: SocketAddr,
    opts: TcpServerOptions,
    factory: F,
) -> Result<(Deployment, TcpServer)>
where
    F: FnOnce() -> H + Send + 'static,
    H: for<'a> AsyncFn(TcpConnection<'a>) -> Result<()> + 'static,
{
    let (tx, rx) = oneshot::channel();
    let group = vx
        .deploy(move || {
            local(move |vertx| async move {
                let server = vertx.serve_tcp_local(addr, opts, factory()).await?;
                tx.send(server).map_err(|_| VertxError::ReplyClosed)
            })
        })
        .await?;
    let server = rx.await.map_err(|_| VertxError::ReplyClosed)?;
    Ok((group.members()[0].clone(), server))
}

async fn pending_server(vx: &Vertx) -> (TcpServer, TcpStream) {
    let entered = Arc::new(Semaphore::new(0));
    let signal = entered.clone();
    let server = vx
        .serve_tcp(ephemeral(), options(1), async move |_| {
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
    let vx = instance();
    let entered = Arc::new(Semaphore::new(0));
    let stopping = Arc::new(Semaphore::new(0));
    let (_, first) = start(&vx, ephemeral(), options(2), {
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
    let (_, second) = start(&vx, addr, options(2), || {
        async |mut connection: TcpConnection<'_>| {
            connection.write_u8(99).await.unwrap();
            Ok(())
        }
    })
    .await
    .unwrap();

    let services = [first.clone(), first.clone()];
    vx.run_on_context(move |vertx| async move { vertx.request_shutdown(&services, GRACE) })
        .unwrap()
        .await
        .unwrap();
    assert_eq!(vx.diagnostics().close_stage, CloseStage::Draining);
    assert!(!vx.is_admission_closed());
    vx.request_close().unwrap();
    vx.request_shutdown(std::slice::from_ref(&second), Duration::ZERO)
        .unwrap();
    tokio::time::timeout(DEADLINE, stopping.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let closing = vx.close();
    tokio::pin!(closing);
    assert!(futures::poll!(&mut closing).is_pending());

    assert!(matches!(
        vx.deploy(|| local(|_| async { Ok(()) })).await,
        Err(VertxError::VertxDraining)
    ));
    let opts = TcpServerOptions::default();
    assert!(matches!(
        vx.serve_tcp(ephemeral(), opts, async |_| Ok(())).await,
        Err(VertxError::VertxDraining)
    ));
    vx.run_on_context(move |vertx| async move {
        assert!(matches!(
            vertx.listen_tcp(ephemeral()).await,
            Err(VertxError::VertxDraining)
        ));
        Ok(())
    })
    .unwrap()
    .await
    .unwrap();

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
    first.wait_closed().await.unwrap();
    second.wait_closed().await.unwrap();
    assert!(vx.is_admission_closed());
    assert_eq!(vx.diagnostics().close_stage, CloseStage::Closed);
}

#[tokio::test]
async fn invalid_instance_drain_leaves_all_services_running() {
    let vx = instance();
    let other = instance();
    let (_, server) = start(&vx, ephemeral(), options(1), || {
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
        vx.request_shutdown(&[server.clone(), foreign], GRACE),
        Err(VertxError::InvalidOptions(_))
    ));
    assert!(matches!(
        vx.request_shutdown(std::slice::from_ref(&server), Duration::MAX),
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
    vx.close().await.unwrap();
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

    let vx = instance();
    let entered = Arc::new(Semaphore::new(0));
    let dropped = Arc::new(AtomicBool::new(false));
    let (_, server) = start(&vx, ephemeral(), options(1), {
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
    vx.request_shutdown(std::slice::from_ref(&server), grace)
        .unwrap();
    for _ in 0..2 {
        assert!(
            matches!(tokio::time::timeout(DEADLINE, vx.wait_closed()).await.unwrap(),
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
        server.wait_closed().await,
        Err(VertxError::TcpDrainTimeout { addr: bound, grace: actual, .. })
            if bound == addr && actual == grace
    ));
}

#[tokio::test]
async fn tcp_drain_deadline_uses_the_service_clock() {
    let vx = instance();
    let (server, mut client) = pending_server(&vx).await;
    let grace = Duration::from_millis(20);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(3600)).await;
    server.request_shutdown(grace).unwrap();
    tokio::time::resume();
    let result = tokio::time::timeout(DEADLINE, server.wait_closed()).await;
    assert!(matches!(
        result.unwrap(),
        Err(VertxError::TcpDrainTimeout { grace: actual, .. }) if actual == grace
    ));
    assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
    vx.close().await.unwrap();
}

#[rstest::rstest]
#[case::server_first(Duration::from_millis(30), GRACE)]
#[case::instance_shorter(GRACE, Duration::from_millis(30))]
#[tokio::test]
async fn overlapping_tcp_drains_record_the_earliest_deadline_once(
    #[case] service_grace: Duration,
    #[case] instance_grace: Duration,
) {
    let vx = Vertx::builder()
        .event_loop_threads(2)
        .worker_threads(1)
        .shutdown_options(ShutdownOptions {
            task_drain_grace: Duration::ZERO,
            ..ShutdownOptions::default()
        })
        .build()
        .unwrap();
    let (server, mut client) = pending_server(&vx).await;
    server.request_shutdown(service_grace).unwrap();
    vx.request_shutdown(&[server.clone(), server.clone()], instance_grace)
        .unwrap();

    let close = tokio::time::timeout(DEADLINE, vx.wait_closed())
        .await
        .unwrap();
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
    let vx = instance();
    let occupied = std::net::TcpListener::bind(ephemeral()).unwrap();
    let result = start(
        &vx,
        occupied.local_addr().unwrap(),
        options(Semaphore::MAX_PERMITS + 1),
        || async |_: TcpConnection<'_>| Ok(()),
    )
    .await;
    assert!(matches!(result, Err(VertxError::InvalidOptions(_))));
    vx.close().await.unwrap();
}

#[tokio::test]
async fn one_capacity_budget_covers_all_registrations_and_replacement() {
    let vx = instance();
    let (entered, mut connections) = mpsc::unbounded_channel();
    let (reported, mut failures) = mpsc::unbounded_channel();
    let (first_reports, second_reports) = (reported.clone(), reported.clone());
    let release = Arc::new(Semaphore::new(0));
    let first_options = options(1).with_exception_handler(move |_| first_reports.send(1).unwrap());
    let (_, first) = start(&vx, ephemeral(), first_options, {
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

    let conflict = start(
        &vx,
        addr,
        options(2),
        || async |_: TcpConnection<'_>| Ok(()),
    )
    .await;
    assert!(matches!(conflict, Err(VertxError::InvalidOptions(_))));
    let second_options =
        options(1).with_exception_handler(move |_| second_reports.send(2).unwrap());
    let (_, second) = start(&vx, addr, second_options, {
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
    let third_options = options(1).with_exception_handler(move |_| reported.send(3).unwrap());
    let (_, third) = start(&vx, addr, third_options, move || {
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
    let mut reports = tokio::time::timeout(DEADLINE, async {
        [
            failures.recv().await.unwrap(),
            failures.recv().await.unwrap(),
        ]
    })
    .await
    .unwrap();
    reports.sort_unstable();
    assert_eq!(reports, [1, serving]);
    drop(client);
    tokio::try_join!(second.shutdown(GRACE), third.shutdown(GRACE)).unwrap();
    vx.close().await.unwrap();
}

#[tokio::test]
async fn connection_panic_is_reported_to_its_service_and_later_connections_continue() {
    let vx = instance();
    let (reported, mut failures) = mpsc::unbounded_channel();
    let (instance_reports, deployment_reports) = (reported.clone(), reported.clone());
    vx.set_exception_handler(move |_| instance_reports.send(("instance", None, "")).unwrap())
        .unwrap();
    let opts = options(1).with_exception_handler(move |error| {
        reported
            .send(("service", ExecutionInfo::current(), error.kind()))
            .unwrap();
    });
    let (deployment, server) = start(&vx, ephemeral(), opts, || {
        async |mut connection: TcpConnection<'_>| {
            let command = connection.read_u8().await.unwrap();
            assert_ne!(command, 0, "connection failed");
            connection.write_u8(command * 2).await.unwrap();
            Ok(())
        }
    })
    .await
    .unwrap();
    deployment
        .set_exception_handler(move |_| deployment_reports.send(("deployment", None, "")).unwrap())
        .unwrap();
    let addr = server.local_addr();
    let mut broken = TcpStream::connect(addr).await.unwrap();
    broken.write_u8(0).await.unwrap();
    let (scope, execution, error) = tokio::time::timeout(DEADLINE, failures.recv())
        .await
        .unwrap()
        .unwrap();
    let execution = execution.unwrap();
    assert_eq!(scope, "service");
    assert_eq!(execution.deployment_id, Some(deployment.id()));
    assert_eq!(error, "panic");
    assert!(execution.event_loop_id.is_some());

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
    server.wait_closed().await.unwrap();
    assert!(matches!(
        failures.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    vx.close().await.unwrap();
}

#[tokio::test]
async fn connection_failures_use_deployment_then_instance_fallback_without_a_service_hook() {
    let vx = instance();
    let (reported, mut failures) = mpsc::unbounded_channel();
    let instance_reports = reported.clone();
    vx.set_exception_handler(move |_| instance_reports.send("instance").unwrap())
        .unwrap();
    let (deployment, server) = start(&vx, ephemeral(), options(1), || {
        async |_: TcpConnection<'_>| Err(VertxError::Other("connection failed".into()))
    })
    .await
    .unwrap();
    deployment
        .set_exception_handler(move |_| reported.send("deployment").unwrap())
        .unwrap();

    let addr = server.local_addr();
    let _first = TcpStream::connect(addr).await.unwrap();
    assert_eq!(
        tokio::time::timeout(DEADLINE, failures.recv())
            .await
            .unwrap(),
        Some("deployment")
    );
    deployment.clear_exception_handler().unwrap();
    let _second = TcpStream::connect(addr).await.unwrap();
    assert_eq!(
        tokio::time::timeout(DEADLINE, failures.recv())
            .await
            .unwrap(),
        Some("instance")
    );
    assert!(matches!(
        failures.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    server.shutdown(GRACE).await.unwrap();
    vx.close().await.unwrap();
}

#[tokio::test]
async fn tcp_bind_error_is_returned_to_the_caller_without_reporting() {
    let vx = instance();
    let occupied = std::net::TcpListener::bind(ephemeral()).unwrap();
    let addr = occupied.local_addr().unwrap();
    let (reported, mut failures) = mpsc::unbounded_channel();
    let instance_reports = reported.clone();
    vx.set_exception_handler(move |_| instance_reports.send("instance").unwrap())
        .unwrap();
    let opts = options(1).with_exception_handler(move |_| reported.send("service").unwrap());
    let result = vx
        .serve_tcp(addr, opts, async |_: TcpConnection<'_>| Ok(()))
        .await;
    assert!(
        matches!(result, Err(VertxError::TcpIo { operation: "bind", addr: actual, kind: std::io::ErrorKind::AddrInUse, .. }) if actual == addr)
    );
    assert!(matches!(
        failures.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    vx.close().await.unwrap();
}

#[tokio::test]
async fn timeout_cancels_connections_even_after_shutdown_waiter_is_dropped() {
    struct Probe(Arc<AtomicBool>);
    impl Drop for Probe {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let vx = instance();
    let dropped = Arc::new(AtomicBool::new(false));
    let ready = Arc::new(Semaphore::new(0));
    let (ctx, server) = start(&vx, ephemeral(), options(1), {
        let dropped = dropped.clone();
        let ready = ready.clone();
        move || {
            async move |_: TcpConnection<'_>| {
                let _probe = Probe(dropped.clone());
                ready.add_permits(1);
                pending().await
            }
        }
    })
    .await
    .unwrap();
    let copy = server.clone();
    ctx.spawn(async move {
        assert!(matches!(
            copy.shutdown(GRACE).await,
            Err(VertxError::WouldDeadlock)
        ));
        Ok(())
    })
    .unwrap()
    .await
    .unwrap();
    let mut client = TcpStream::connect(server.local_addr()).await.unwrap();
    tokio::time::timeout(DEADLINE, ready.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let grace = Duration::from_millis(50);
    {
        let mut shutdown = std::pin::pin!(server.shutdown(grace));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(shutdown.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
    }
    server.request_shutdown(GRACE).unwrap();
    assert!(
        matches!(tokio::time::timeout(DEADLINE, server.wait_closed()).await.unwrap(),
            Err(VertxError::TcpDrainTimeout { grace: actual, .. }) if actual == grace)
    );
    assert!(matches!(server.shutdown(GRACE).await,
            Err(VertxError::TcpDrainTimeout { grace: actual, .. }) if actual == grace));
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
    vx.close().await.unwrap();
}

#[tokio::test]
async fn owning_context_can_request_shutdown_and_an_external_waiter_observes_drain() {
    let vx = instance();
    let entered = Arc::new(Semaphore::new(0));
    let draining = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    let (deployment, server) = start(&vx, ephemeral(), options(1), {
        let entered = entered.clone();
        let draining = draining.clone();
        let release = release.clone();
        move || {
            async move |mut connection: TcpConnection<'_>| {
                entered.add_permits(1);
                connection.stopping().await;
                draining.add_permits(1);
                release.acquire().await.unwrap().forget();
                connection.write_u8(42).await.unwrap();
                Ok(())
            }
        }
    })
    .await
    .unwrap();

    assert!(matches!(
        server.request_shutdown(Duration::MAX),
        Err(VertxError::InvalidOptions(_))
    ));
    let mut client = TcpStream::connect(server.local_addr()).await.unwrap();
    tokio::time::timeout(DEADLINE, entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();

    let owned = server.clone();
    deployment
        .spawn(async move {
            owned.request_shutdown(GRACE)?;
            assert!(matches!(
                owned.wait_closed().await,
                Err(VertxError::WouldDeadlock)
            ));
            Ok(())
        })
        .unwrap()
        .await
        .unwrap();
    tokio::time::timeout(DEADLINE, draining.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let closed = server.wait_closed();
    tokio::pin!(closed);
    assert!(futures::poll!(&mut closed).is_pending());

    release.add_permits(1);
    assert_eq!(
        tokio::time::timeout(DEADLINE, client.read_u8())
            .await
            .unwrap()
            .unwrap(),
        42
    );
    tokio::time::timeout(DEADLINE, closed)
        .await
        .unwrap()
        .unwrap();
    vx.close().await.unwrap();
}

#[tokio::test]
async fn external_shutdown_timeout_leaves_connection_abort_on_the_event_loop() {
    let vx = instance();
    let entered = Arc::new(Semaphore::new(0));
    let (deployment, server) = start(&vx, ephemeral(), options(1), {
        let entered = entered.clone();
        move || {
            async move |_: TcpConnection<'_>| {
                entered.add_permits(1);
                pending().await
            }
        }
    })
    .await
    .unwrap();
    let mut client = TcpStream::connect(server.local_addr()).await.unwrap();
    tokio::time::timeout(DEADLINE, entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let (paused, blocking) = oneshot::channel();
    let (release, resume) = std::sync::mpsc::channel();
    let owner = deployment
        .spawn(async move {
            paused.send(()).ok();
            resume.recv().ok();
            Ok(())
        })
        .unwrap();
    tokio::time::timeout(DEADLINE, blocking)
        .await
        .unwrap()
        .unwrap();
    let result =
        tokio::time::timeout(Duration::from_millis(25), server.shutdown(Duration::ZERO)).await;
    release.send(()).unwrap();
    assert!(result.is_err(), "the caller's timeout should elapse first");
    owner.await.unwrap();

    assert!(matches!(
        tokio::time::timeout(DEADLINE, server.wait_closed()).await.unwrap(),
        Err(VertxError::TcpDrainTimeout { grace, .. }) if grace.is_zero()
    ));
    assert_eq!(
        tokio::time::timeout(DEADLINE, client.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    drop(std::net::TcpListener::bind(server.local_addr()).unwrap());
    vx.close().await.unwrap();
}

#[tokio::test]
async fn bind_failure_rolls_back_and_raw_registration_conflicts() {
    let vx = instance();
    let reserve = std::net::TcpListener::bind(ephemeral()).unwrap();
    let addr = reserve.local_addr().unwrap();
    let opts = options(2);
    let result = start(&vx, addr, opts.clone(), || {
        async |_: TcpConnection<'_>| Ok(())
    })
    .await;
    assert!(matches!(
        result,
        Err(VertxError::TcpIo {
            operation: "bind",
            kind: std::io::ErrorKind::AddrInUse,
            ..
        })
    ));
    drop(reserve);

    let (id, server) = start(&vx, addr, opts, || async |_: TcpConnection<'_>| Ok(()))
        .await
        .unwrap();
    let vertx = vx.clone();
    id.spawn(async move {
        assert!(matches!(
            vertx.listen_tcp(addr).await,
            Err(VertxError::InvalidOptions(_))
        ));
        Ok(())
    })
    .unwrap()
    .await
    .unwrap();
    id.stop().await.unwrap();
    server.wait_closed().await.unwrap();
    let rebound = std::net::TcpListener::bind(addr).unwrap();
    drop(rebound);
    vx.close().await.unwrap();
}

#[tokio::test]
async fn managed_server_uses_its_creation_scope_when_polled_in_another_instance() {
    let origin = instance();
    let poller = instance();
    let (deployment, execution) = capture(&origin).await;
    let vertx = origin.clone();
    let startup = deployment
        .spawn(async move {
            Ok(vertx.serve_tcp(
                ephemeral(),
                options(1),
                async move |mut connection: TcpConnection<'_>| {
                    assert_eq!(ExecutionInfo::current(), Some(execution));
                    connection.write_u8(42).await.unwrap();
                    Ok(())
                },
            ))
        })
        .unwrap()
        .await
        .unwrap();
    let server = poller
        .run_on_context(move |_| startup)
        .unwrap()
        .await
        .unwrap();
    let addr = server.local_addr();
    let mut client = TcpStream::connect(addr).await.unwrap();
    assert_eq!(
        tokio::time::timeout(DEADLINE, client.read_u8())
            .await
            .unwrap()
            .unwrap(),
        42
    );

    deployment.stop().await.unwrap();
    server.wait_closed().await.unwrap();
    origin.close().await.unwrap();
    poller.close().await.unwrap();
}

#[tokio::test]
async fn external_server_runs_a_local_connection_future_and_closes_with_vertx() {
    let vx = instance();
    let started = vx.serve_tcp(
        ephemeral(),
        options(1),
        async move |mut connection: TcpConnection<'_>| {
            let state = Rc::new(42u8);
            let before = vertx_rs::ExecutionInfo::current().unwrap();
            assert!(before.deployment_id.is_none());
            assert_eq!(connection.read_u8().await.unwrap(), *state);
            assert_eq!(vertx_rs::ExecutionInfo::current(), Some(before));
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

    vx.close().await.unwrap();
    server.wait_closed().await.unwrap();
    drop(std::net::TcpListener::bind(addr).unwrap());
}
