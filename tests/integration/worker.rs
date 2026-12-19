//! Native Worker scheduling, parallelism, migration and destructor ownership.

use super::support::{vertx, worker};
use rstest::rstest;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use vertx_rs::Vertx;
use vertx_rs::diagnostics::{ExecutionInfo, ExecutorThread};
use vertx_rs::eventbus::RequestAddress;

#[rstest]
#[tokio::test]
async fn worker_verticle_processes_messages(vertx: Vertx) {
    const DOUBLE: RequestAddress<u64, u64> = RequestAddress::new("worker");
    vertx
        .deploy_worker(worker(|ctx| async move {
            assert!(vertx_rs::EventLoopContext::try_current().is_err());
            assert_eq!(ctx.vertx().diagnostics_snapshot().active_consumers, 0);

            let startup = ExecutionInfo::current().unwrap();
            ctx.vertx()
                .event_bus()
                .consumer(&DOUBLE)?
                .register(move |request| async move {
                    assert_eq!(ExecutionInfo::current(), Some(startup));
                    tokio::task::yield_now().await;
                    let execution = ExecutionInfo::current().unwrap();
                    assert_eq!(execution, startup);
                    assert_eq!(execution.executor_thread, ExecutorThread::Worker);
                    let doubled = *request.body() * 2;
                    request.reply(doubled)
                })?;
            Ok(())
        }))
        .await
        .unwrap();
    assert_eq!(vertx.event_bus().request(&DOUBLE, 21).await.unwrap(), 42);
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn worker_contexts_can_execute_in_parallel() {
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(4)
        .build()
        .unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let mut jobs = Vec::new();
    for _ in 0..2 {
        let task_vertx = vertx.clone();
        let b = barrier.clone();
        jobs.push(tokio::spawn(async move {
            task_vertx
                .deploy_worker(worker(move |_| async move {
                    b.wait();
                    Ok(())
                }))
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
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn worker_and_blocking_use_disjoint_fixed_thread_sets() {
    use std::collections::HashSet;
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .default_blocking_pool(vertx_rs::runtime::BlockingPoolOptions::new(2, 4))
        .build()
        .unwrap();
    let threads = Arc::new(Mutex::new(HashSet::new()));
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let mut deployments = Vec::new();
    for _ in 0..2 {
        let (task_vertx, threads, barrier) = (vertx.clone(), threads.clone(), barrier.clone());
        deployments.push(tokio::spawn(async move {
            task_vertx
                .deploy_worker(worker(move |_| async move {
                    threads.lock().unwrap().insert(std::thread::current().id());
                    barrier.wait();
                    Ok(())
                }))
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
        vertx
            .spawn_blocking(move || {
                threads.lock().unwrap().insert(std::thread::current().id());
                barrier.wait();
            })
            .unwrap()
    });
    for result in futures::future::join_all(jobs).await {
        result.unwrap();
    }
    assert_eq!(threads.lock().unwrap().len(), 2);
    assert_eq!(blocking_threads.lock().unwrap().len(), 2);
    assert!(
        threads
            .lock()
            .unwrap()
            .is_disjoint(&blocking_threads.lock().unwrap())
    );
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn worker_can_use_eventloop_io_and_timer_drivers_without_changing_executor() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let vertx = Vertx::builder()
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
    vertx
        .deploy_worker(worker(move |ctx| async move {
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
            ctx.run_until_stopping(tokio::time::sleep(Duration::from_millis(1)))
                .await
                .unwrap();
            let mut periodic = tokio::time::interval(Duration::from_millis(1));
            periodic.tick().await;
            assert_eq!(ExecutionInfo::current().unwrap().deployment_id, id);
            assert_eq!(std::thread::current().id(), thread);
            assert!(matches!(
                ExecutionInfo::current().map(|info| info.executor_thread),
                Some(ExecutorThread::Worker)
            ));
            Ok(())
        }))
        .await
        .unwrap();
    server.await.unwrap();
    vertx.close().await.unwrap();
}
