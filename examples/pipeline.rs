//! Source → 两个 Hasher EventLoop → Worker Sink；所有同步计算共用两个 OS Worker。
//!
//! 运行：RUST_LOG=vertx_rs=debug cargo run --example pipeline
//! LOG_FORMAT=json 输出结构化日志；预期：五个校验和，close 后 active_tasks=0。
//! Source 使用 pipe_to，Sink 使用 Stream::take 定义有限传输；小容量队列向上游传递背压。
//! ordered 只保证同来源 VertxHandle 的 blocking FIFO，不保证全流水线输出顺序。
//! 每个 Hasher 的循环等上一条处理完成，再取下一条。两个 Hasher 可以并行处理。
//! deploy_with 用同一份强类型配置部署两个 Hasher；结果按 seed 排序后展示。
mod support;
use futures::{StreamExt, TryStreamExt};
use std::num::NonZeroUsize;
use std::time::Duration;
use tokio::sync::oneshot;
use vertx_rs::{
    ConsumerOptions, DeploymentOptions, DiagnosticsOptions, Result, Verticle, Vertx, VertxError,
    VertxHandle, WorkerVerticle, pipe_to,
};
struct Source;
impl Verticle for Source {
    async fn start(&mut self, vertx: VertxHandle) -> Result<()> {
        let bus = vertx.event_bus()?;
        // Finite source: EOF flushes and closes only this address-bound adapter.
        let source = futures::stream::iter((1..=5u64).map(Ok));
        let handle = vertx.spawn_local(pipe_to(source, bus.sink("hash")?))?;
        println!("source task={}", handle.id()); // 丢弃句柄只分离等待者，部署继续管理任务。
        Ok(())
    }
}
// 模拟批量校验工作，避免把微不足道的乘法转交线程池。
fn checksum(seed: u64) -> u64 {
    (0..100_000u64).fold(seed, |hash, value| {
        hash.rotate_left(5).wrapping_add(value ^ seed)
    })
}
struct HashConfig {
    salt: u64,
}
struct Hasher {
    salt: u64,
}
impl Verticle for Hasher {
    async fn start(&mut self, vertx: VertxHandle) -> Result<()> {
        let salt = self.salt;
        let bus = vertx.event_bus()?;
        let mut inbox =
            bus.consumer_with::<u64>("hash", ConsumerOptions::new().with_capacity(1))?;
        let task_vertx = vertx.clone();
        vertx.spawn_local(async move {
            while let Some(env) = inbox.recv().await? {
                let seed = env.into_body();
                // 两个 blocking Future 共用固定 Worker 池并同时等待结果。
                let (ordered, unordered) = futures::try_join!(
                    task_vertx.execute_blocking(move || Ok(checksum(seed ^ salt))),
                    task_vertx.execute_blocking_unordered(move || Ok(checksum(seed ^ salt))),
                )?;
                assert_eq!(ordered, unordered);
                bus.send("sink", (seed, ordered)).await?;
            }
            Ok(())
        })?;
        Ok(())
    }
}
struct Sink {
    done: Option<oneshot::Sender<Vec<(u64, u64)>>>,
}
impl WorkerVerticle for Sink {
    async fn start(&mut self, vertx: VertxHandle) -> Result<()> {
        let done = self.done.take().expect("start is called once");
        let consumer = vertx
            .event_bus()?
            .consumer_with::<(u64, u64)>("sink", ConsumerOptions::new().with_capacity(1))?;
        vertx.spawn(async move {
            // EventBus has no natural EOF: take(5) defines this operation's end.
            // Only one-way bodies are collected; headers/reply are not forwarded.
            let results = consumer
                .take(5)
                .map_ok(|env| env.into_body())
                .try_collect::<Vec<_>>()
                .await?;
            done.send(results).ok();
            Ok(())
        })?;
        Ok(())
    }
}
async fn run(vx: &Vertx) -> Result<()> {
    let (tx, rx) = oneshot::channel();
    vx.deploy_worker(|| Sink { done: Some(tx) }).await?;
    let config = HashConfig { salt: 0x5a5a };
    let salt = config.salt;
    let hashers = vx
        .deploy_with(
            |config| Hasher { salt: config.salt },
            DeploymentOptions::new()
                .instances(NonZeroUsize::new(2).unwrap())
                .config(config),
        )
        .await?;
    assert_eq!(hashers.members().len(), 2);
    println!(
        "deployed {} hashers with shared salt={salt:#x}",
        hashers.members().len()
    );
    vx.deploy(|| Source).await?;
    print_snapshot("running", vx);
    let mut results = tokio::time::timeout(Duration::from_secs(2), rx)
        .await
        .map_err(|_| VertxError::Timeout(Duration::from_secs(2)))?
        .map_err(|_| VertxError::ReplyClosed)?;
    results.sort();
    for &(seed, hash) in &results {
        assert_eq!(checksum(seed ^ salt), hash);
    }
    println!("sink got: {results:?}");
    hashers.stop().await?;
    Ok(())
}
fn print_snapshot(label: &str, vx: &Vertx) {
    let snapshot = vx.diagnostics();
    println!(
        "{label}: deployments={}, tasks={}, ready={}, blocking(wait/run)={}/{}, close={}",
        snapshot.active_deployments,
        snapshot.active_tasks,
        snapshot.ready_tasks,
        snapshot.blocking_waiting,
        snapshot.blocking_running,
        snapshot.close_stage
    );
    println!(
        "  queues: queued={}, reserved={}, waiting={}, full_events={}",
        snapshot.queued_messages,
        snapshot.reserved_slots,
        snapshot.waiting_senders,
        snapshot.queue_full_events
    );
    for queue in snapshot.queues {
        println!(
            "  {} / consumer#{}: {}/{}, reserved={}, waiting={}",
            queue.address,
            queue.consumer_id,
            queue.queued,
            queue.capacity,
            queue.reserved,
            queue.waiting_senders
        );
    }
    for task in snapshot.tasks {
        println!(
            "  {} {} {:?}, elapsed={:?}",
            task.task_id, task.context_id, task.stage, task.elapsed
        );
    }
    for thread in snapshot.threads {
        println!(
            "  {:?}: {} {}, running={:?}",
            thread.thread_id,
            thread.task_id,
            thread.operation,
            thread.started_at.elapsed()
        );
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    support::init_tracing();
    let vx = Vertx::builder()
        .event_loop_threads(2)
        .worker_threads(2)
        .diagnostics(DiagnosticsOptions {
            task_details: true,
            queue_details: true,
            max_queue_details: 32,
            max_task_details: 32,
            ..Default::default()
        })
        .build()?;
    let outcome = support::bounded(run(&vx)).await;
    let result = support::finish(&vx, outcome).await;
    print_snapshot("closed", &vx);
    result
}
