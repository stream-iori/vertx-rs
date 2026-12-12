use super::support::{call_on_context, capture};
use std::future::pending;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Semaphore, oneshot};
use vertx_rs::{ExecutionInfo, TcpConnection, VertxError};

#[path = "../../../tests/shared/tcp_server.rs"]
mod fixture;
use fixture::{DEADLINE, GRACE, ephemeral, instance, options, start};

#[tokio::test]
async fn drain_deadline_cancels_connections_even_without_polling_the_shutdown_future() {
    struct Probe(Arc<AtomicBool>);
    impl Drop for Probe {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let runtime = instance();
    let vx = runtime.vertx();
    let dropped = Arc::new(AtomicBool::new(false));
    let ready = Arc::new(Semaphore::new(0));
    let (ctx, server) = start(vx, ephemeral(), options(1), {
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
    ctx.context()
        .unwrap()
        .spawn(async move {
            assert!(matches!(
                copy.closed().await,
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
    drop(server.shutdown(grace));
    drop(server.shutdown(GRACE));
    assert!(
        matches!(tokio::time::timeout(DEADLINE, server.closed()).await.unwrap(),
            Err(VertxError::TcpDrainTimeout { grace: actual, .. }) if actual == grace)
    );
    assert!(matches!(server.shutdown(GRACE).await,
            Err(VertxError::TcpDrainTimeout { grace: actual, .. }) if actual == grace));
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn owning_context_can_start_shutdown_and_an_external_waiter_observes_drain() {
    let runtime = instance();
    let vx = runtime.vertx();
    let entered = Arc::new(Semaphore::new(0));
    let draining = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    let (deployment, server) = start(vx, ephemeral(), options(1), {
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
        server.shutdown(Duration::MAX).await,
        Err(VertxError::InvalidOptions(_))
    ));
    let mut client = TcpStream::connect(server.local_addr()).await.unwrap();
    tokio::time::timeout(DEADLINE, entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();

    let owned = server.clone();
    let shutdown = deployment
        .context()
        .unwrap()
        .spawn(async move {
            let shutdown = owned.shutdown(GRACE);
            assert!(matches!(
                owned.closed().await,
                Err(VertxError::WouldDeadlock)
            ));
            Ok(shutdown)
        })
        .unwrap()
        .await
        .unwrap();
    tokio::time::timeout(DEADLINE, draining.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let closed = server.closed();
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
    tokio::time::timeout(DEADLINE, async {
        let (initiated, observed) = tokio::join!(shutdown, closed);
        initiated?;
        observed
    })
    .await
    .unwrap()
    .unwrap();
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn external_shutdown_timeout_leaves_connection_abort_on_the_event_loop() {
    let runtime = instance();
    let vx = runtime.vertx();
    let entered = Arc::new(Semaphore::new(0));
    let (deployment, server) = start(vx, ephemeral(), options(1), {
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
        .context()
        .unwrap()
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
        tokio::time::timeout(DEADLINE, server.closed()).await.unwrap(),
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
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn bind_failure_rolls_back_and_raw_registration_conflicts() {
    let runtime = instance();
    let vx = runtime.vertx();
    let reserve = std::net::TcpListener::bind(ephemeral()).unwrap();
    let addr = reserve.local_addr().unwrap();
    let opts = options(2);
    let result = start(vx, addr, opts.clone(), || {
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

    let (id, server) = start(vx, addr, opts, || async |_: TcpConnection<'_>| Ok(()))
        .await
        .unwrap();
    let vertx = vx.clone();
    id.context()
        .unwrap()
        .spawn(async move {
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
    server.closed().await.unwrap();
    let rebound = std::net::TcpListener::bind(addr).unwrap();
    drop(rebound);
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn managed_server_uses_its_creation_scope_when_polled_in_another_instance() {
    let origin_runtime = instance();
    let origin = origin_runtime.vertx().clone();
    let poller_runtime = instance();
    let poller = poller_runtime.vertx().clone();
    let (deployment, execution) = capture(&origin).await;
    let vertx = origin.clone();
    let startup = deployment
        .context()
        .unwrap()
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
    let startup_task = call_on_context(&poller, move |vertx| vertx.spawn_local(startup))
        .await
        .unwrap();
    let server = startup_task.await.unwrap();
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
    server.closed().await.unwrap();
    origin_runtime.close().await.unwrap();
    poller_runtime.close().await.unwrap();
}
