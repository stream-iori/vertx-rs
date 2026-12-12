//! Source → 两个 Hasher → Worker Collector。容量为 1 的队列把背压传回上游。
//! cargo run --example pipeline
mod support;

use std::sync::Arc;
use support::batch::Batch;
use vertx_rs::{
    Result, Verticle, Vertx, VertxRuntime, WorkerVerticle, eventbus::ConsumerOptions,
    eventbus::MessageAddress, eventbus::RequestAddress,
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
    async fn start(&mut self, vertx: &vertx_rs::LocalContext) -> Result<()> {
        let bus = vertx.event_bus();
        vertx.spawn(async move {
            for seed in SEEDS {
                if let Err(error) = bus.send(&HASH, seed).await {
                    eprintln!("{error}");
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
    async fn start(&mut self, vertx: &vertx_rs::LocalContext) -> Result<()> {
        let salt = self.salt;

        let instance = vertx.scope();
        let bus = vertx.event_bus();
        vertx
            .consumer_with(
                &HASH,
                ConsumerOptions::new()
                    .with_capacity(1)
                    .with_max_in_flight(1),
            )?
            .handler(move |message| {
                let instance = instance.clone();
                let bus = bus.clone();
                async move {
                    let seed = message.into_body();

                    hash_seed(&instance, &bus, seed, salt).await
                }
            })?;
        Ok(())
    }
}

async fn hash_seed(
    vertx: &vertx_rs::task::TaskScope,
    bus: &vertx_rs::eventbus::EventBus,
    seed: u64,
    salt: u64,
) -> Result<()> {
    let checksum = vertx.spawn_blocking(move || checksum(seed ^ salt))?.await?;

    // 结果邮箱满时暂停这个回调，上游会逐步感受到背压。
    let result = HashResult { seed, checksum };

    bus.send(&RESULTS, result).await
}

// 模拟可感知的同步计算量。
fn checksum(seed: u64) -> u64 {
    (0..100_000u64).fold(seed, |hash, value| {
        hash.rotate_left(5).wrapping_add(value ^ seed)
    })
}

struct Collector;

impl WorkerVerticle for Collector {
    async fn start(&mut self, vertx: &vertx_rs::WorkerContext) -> Result<()> {
        let batch = Arc::new(Batch::new(SEEDS.len()));

        let results = batch.clone();
        vertx
            .consumer_with(&RESULTS, ConsumerOptions::new().with_capacity(1))?
            .handler(move |message| results.record(message.into_body()))?;
        vertx
            .request_consumer(&COLLECT)?
            .handler(move |request| batch.collect(request.into_parts().2))?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    // 先启动下游，确保上游开始发送时接收方已经登记。
    vertx.deploy_worker(Collector).await?;

    let salt = 0x5a5a;

    let hashers = vertx.deploy_many(2, move |_| Hasher { salt }).await?;
    assert_eq!(hashers.members().len(), 2);
    println!(
        "deployed {} hashers with shared salt={salt:#x}",
        hashers.members().len()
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

    hashers.stop().await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let mut runtime = VertxRuntime::builder()
        .event_loop_threads(2)
        .worker_threads(2)
        .build()?;

    support::run_and_close(&mut runtime, run).await?;
    println!("close={}", runtime.vertx().diagnostics().close_stage);
    Ok(())
}
