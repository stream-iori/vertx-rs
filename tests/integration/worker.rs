//! Native Worker scheduling, parallelism, migration and destructor ownership.

use super::support::{vx, worker};
use rstest::rstest;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use vertx_rs::{ExecutionInfo, ExecutorThread, RequestAddress, Vertx, VertxError};

#[rstest]
#[tokio::test]
async fn worker_verticle_processes_messages(vx: Vertx) {
    const DOUBLE: RequestAddress<u64, u64> = RequestAddress::new("worker");
    vx.deploy_worker(|| {
        worker(|vertx| async move {
            let bus = vertx.event_bus();
            assert!(matches!(
                bus.consumer(&DOUBLE)?.handler_local(|env| env.reply(0)),
                Err(VertxError::ContextMismatch)
            ));
            assert!(matches!(
                bus.consumer(&DOUBLE)?
                    .processor_local(async |env| env.reply(0)),
                Err(VertxError::ContextMismatch)
            ));
            assert_eq!(vertx.diagnostics().active_consumers, 0);
            let startup = ExecutionInfo::current().unwrap();
            bus.consumer(&DOUBLE)?
                .processor(move |request| async move {
                    assert_eq!(ExecutionInfo::current(), Some(startup));
                    tokio::task::yield_now().await;
                    let execution = ExecutionInfo::current().unwrap();
                    assert_eq!(execution, startup);
                    assert_eq!(execution.thread, ExecutorThread::Worker);
                    let doubled = *request.body() * 2;
                    request.reply(doubled)
                })?;
            Ok(())
        })
    })
    .await
    .unwrap();
    assert_eq!(vx.event_bus().request(&DOUBLE, 21).await.unwrap(), 42);
    vx.close().await.unwrap();
}

#[tokio::test]
async fn worker_contexts_can_execute_in_parallel() {
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(4)
        .build()
        .unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let mut jobs = Vec::new();
    for _ in 0..2 {
        let v = vx.clone();
        let b = barrier.clone();
        jobs.push(tokio::spawn(async move {
            v.deploy_worker(move || {
                worker(move |_| async move {
                    b.wait();
                    Ok(())
                })
            })
            .await
        }));
    }
    for job in jobs {
        tokio::time::timeout(Duration::from_secs(2), job)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    vx.close().await.unwrap();
}

#[tokio::test]
async fn worker_and_blocking_use_exactly_the_same_fixed_thread_set() {
    use std::collections::HashSet;
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()
        .unwrap();
    let threads = Arc::new(Mutex::new(HashSet::new()));
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let mut deployments = Vec::new();
    for _ in 0..2 {
        let (v, threads, barrier) = (vx.clone(), threads.clone(), barrier.clone());
        deployments.push(tokio::spawn(async move {
            v.deploy_worker(move || {
                worker(move |_| async move {
                    threads.lock().unwrap().insert(std::thread::current().id());
                    barrier.wait();
                    Ok(())
                })
            })
            .await
        }));
    }
    for deployment in deployments {
        deployment.await.unwrap().unwrap();
    }
    let blocking_threads = Arc::new(Mutex::new(HashSet::new()));
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let jobs = (0..2).map(|_| {
        let (barrier, threads) = (barrier.clone(), blocking_threads.clone());
        vx.execute_blocking(move || {
            threads.lock().unwrap().insert(std::thread::current().id());
            barrier.wait();
            Ok(())
        })
    });
    for result in futures::future::join_all(jobs).await {
        result.unwrap();
    }
    assert_eq!(threads.lock().unwrap().len(), 2);
    assert_eq!(*threads.lock().unwrap(), *blocking_threads.lock().unwrap());
    vx.close().await.unwrap();
}

#[tokio::test]
async fn worker_can_use_eventloop_io_and_timer_drivers_without_changing_executor() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut byte = [0];
        socket.read_exact(&mut byte).await.unwrap();
        socket.write_all(&[byte[0] + 1]).await.unwrap();
    });
    vx.deploy_worker(move || {
        worker(move |vertx| async move {
            let id = ExecutionInfo::current().unwrap().deployment_id;
            let thread = std::thread::current().id();
            let mut socket = tokio::time::timeout(
                Duration::from_secs(2),
                tokio::net::TcpStream::connect(address),
            )
            .await
            .unwrap()
            .unwrap();
            socket.write_all(&[41]).await.unwrap();
            let mut byte = [0];
            socket.read_exact(&mut byte).await.unwrap();
            assert_eq!(byte, [42]);
            vertx.timer(Duration::from_millis(1))?.await?;
            let mut periodic = vertx.periodic(Duration::ZERO, Duration::from_millis(1))?;
            periodic.tick().await?;
            assert_eq!(ExecutionInfo::current().unwrap().deployment_id, id);
            assert_eq!(std::thread::current().id(), thread);
            assert!(matches!(
                ExecutionInfo::current().map(|info| info.thread),
                Some(ExecutorThread::Worker)
            ));
            Ok(())
        })
    })
    .await
    .unwrap();
    server.await.unwrap();
    vx.close().await.unwrap();
}
