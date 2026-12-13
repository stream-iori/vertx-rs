//! Source → 两个 Hasher → Worker Collector。容量为 1 的队列把背压传回上游。
//! cargo run --example pipeline

mod support;

use std::sync::Arc;
use support::batch::Batch;
use vertx_rs::{
    ContextHandle, EventLoopContext, Result, Verticle, Vertx, VertxRuntime, WorkerContext,
    WorkerVerticle,
    eventbus::{EventBus, MessageAddress, RequestAddress},
};

#[derive(Debug, PartialEq, Eq)]
struct HashResult {
    seed: u64,
    checksum: u64,
}

const HASH: MessageAddress<u64> = MessageAddress::new("hash");
const RESULTS: MessageAddress<HashResult> = MessageAddress::new("results");
const COLLECT: RequestAddress<(), Vec<HashResult>> = RequestAddress::new("results.collect");
const SEEDS: [u64; 5] = [1, 2, 3, 4, 5];

struct Source;

impl Verticle for Source {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let event_bus = ctx.vertx().event_bus();
        ctx.spawn(async move {
            for seed in SEEDS {
                if let Err(error) = event_bus.send(&HASH, seed).await {
                    tracing::error!(%error, seed, "发送种子失败");
                    break;
                }
            }
        })?;
        Ok(())
    }
}

struct Hasher {
    salt: u64,
}

impl Verticle for Hasher {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let salt = self.salt;
        let context_handle = ctx.handle();
        let event_bus = ctx.vertx().event_bus();
        event_bus
            .consumer(&HASH)?
            .queue_capacity(1)
            .max_concurrency(1)
            .register(move |message| {
                let context_handle = context_handle.clone();
                let event_bus = event_bus.clone();
                async move { hash_seed(&context_handle, &event_bus, message.into_body(), salt).await }
            })?;
        Ok(())
    }
}

async fn hash_seed(
    context_handle: &ContextHandle,
    event_bus: &EventBus,
    seed: u64,
    salt: u64,
) -> Result<()> {
    let checksum = context_handle
        .spawn_blocking(move || checksum(seed ^ salt))?
        .await?;

    // 结果邮箱满时暂停这个回调，上游会逐步感受到背压。
    event_bus
        .send(&RESULTS, HashResult { seed, checksum })
        .await
}

// 模拟可感知的同步计算量。
fn checksum(seed: u64) -> u64 {
    (0..100_000u64).fold(seed, |hash, value| {
        hash.rotate_left(5).wrapping_add(value ^ seed)
    })
}

struct Collector;

impl WorkerVerticle for Collector {
    async fn start(&mut self, ctx: &WorkerContext) -> Result<()> {
        let event_bus = ctx.vertx().event_bus();
        let batch = Arc::new(Batch::new(SEEDS.len()));

        let results = batch.clone();
        event_bus
            .consumer(&RESULTS)?
            .queue_capacity(1)
            .register(move |message| results.record(message.into_body()))?;
        event_bus.on_request(&COLLECT, move |request| {
            batch.collect(request.into_parts().2)
        })?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    // 先启动下游，确保上游开始发送时接收方已经登记。
    vertx.deploy_worker(Collector).await?;

    let salt = 0x5a5a;
    let group = vertx.deploy_many(2, move |_| Hasher { salt }).await?;
    assert_eq!(group.members().len(), 2);
    println!(
        "deployed {} hashers with shared salt={salt:#x}",
        group.members().len()
    );

    vertx.deploy(Source).await?;

    let mut results = vertx.event_bus().request(&COLLECT, ()).await?;
    results.sort_unstable_by_key(|result| result.seed);
    let expected = SEEDS.map(|seed| HashResult {
        seed,
        checksum: checksum(seed ^ salt),
    });
    assert_eq!(results, expected);
    println!("collected: {results:?}");

    group.stop().await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let mut runtime = VertxRuntime::builder()
        .event_loop_threads(2)
        .worker_threads(2)
        .build()?;

    support::run_and_close(&mut runtime, run).await?;
    println!(
        "close={}",
        runtime.vertx().diagnostics_snapshot().close_stage
    );
    Ok(())
}
