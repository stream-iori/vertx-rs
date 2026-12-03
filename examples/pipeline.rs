//! Source → 两个 Hasher → Worker Collector。容量为 1 的队列把背压传回上游。
//! cargo run --example pipeline
mod support;

use std::num::NonZeroUsize;
use tokio::sync::oneshot;
use vertx_rs::{
    ConsumerOptions, DeploymentOptions, MessageAddress, Result, Verticle, Vertx, WorkerVerticle,
};

#[derive(Debug, PartialEq, Eq)]
struct HashResult {
    seed: u64,
    checksum: u64,
}

const HASH: MessageAddress<u64> = MessageAddress::new("hash");
const RESULTS: MessageAddress<HashResult> = MessageAddress::new("results");
const SEEDS: [u64; 5] = [1, 2, 3, 4, 5];

struct Source;

impl Verticle for Source {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let bus = vertx.event_bus();
        vertx.spawn_local(async move {
            for seed in SEEDS {
                // let sending = bus.send(&HASH, seed);
                // let send_result = sending.await;
                // send_result?;
                bus.send(&HASH, seed).await?;
            }
            Ok(())
        })?;
        Ok(())
    }
}

struct HashConfig {
    salt: u64,
}

struct Hasher {
    salt: u64,
}

impl Verticle for Hasher {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let salt = self.salt;
        let bus = vertx.event_bus();
        let instance = vertx.clone();
        bus.consumer_with(&HASH, ConsumerOptions::new().with_capacity(1))?
            .handler(move |message| {
                let instance = instance.clone();
                async move {
                    let seed = message.into_body();
                    // let processing = hash_seed(&instance, seed, salt);
                    // processing.await
                    hash_seed(&instance, seed, salt).await
                }
            })?;
        Ok(())
    }
}

async fn hash_seed(vertx: &Vertx, seed: u64, salt: u64) -> Result<()> {
    // let work = vertx.execute_blocking(move || Ok(checksum(seed ^ salt)));
    // let work_result = work.await;
    // let checksum = work_result?;
    let checksum = vertx
        .execute_blocking(move || Ok(checksum(seed ^ salt)))
        .await?;

    // 结果邮箱满时暂停这个回调，上游会逐步感受到背压。
    let bus = vertx.event_bus();
    let result = HashResult { seed, checksum };
    // let sending = bus.send(&RESULTS, result);
    // sending.await
    bus.send(&RESULTS, result).await
}

// 模拟可感知的同步计算量。
fn checksum(seed: u64) -> u64 {
    (0..100_000u64).fold(seed, |hash, value| {
        hash.rotate_left(5).wrapping_add(value ^ seed)
    })
}

struct Collector {
    results_ready: Option<oneshot::Sender<Vec<HashResult>>>,
}

impl WorkerVerticle for Collector {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let mut results_ready = self.results_ready.take();
        let mut batch = Vec::with_capacity(SEEDS.len());
        vertx
            .event_bus()
            .consumer_with(&RESULTS, ConsumerOptions::new().with_capacity(1))?
            .handler(move |message| {
                if results_ready.is_none() {
                    return Ok(());
                }
                batch.push(message.into_body());
                if batch.len() == SEEDS.len() {
                    results_ready
                        .take()
                        .expect("batch is still collecting")
                        .send(std::mem::take(&mut batch))
                        .map_err(|_| support::channel_closed("collector output"))
                } else {
                    Ok(())
                }
            })?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    // 先启动下游，确保上游开始发送时接收方已经登记。
    let (results_ready, collected) = oneshot::channel();
    let create_collector = || Collector {
        results_ready: Some(results_ready),
    };
    // let collector_deployment = vertx.deploy_worker(create_collector);
    // let collector_result = collector_deployment.await;
    // collector_result?;
    vertx.deploy_worker(create_collector).await?;

    let salt = 0x5a5a;
    let options = DeploymentOptions::new()
        .instances(NonZeroUsize::new(2).unwrap())
        .config(HashConfig { salt });
    // let hasher_deployment = vertx.deploy_with(|config| Hasher { salt: config.salt }, options);
    // let hasher_result = hasher_deployment.await;
    // let hashers = hasher_result?;
    let hashers = vertx
        .deploy_with(|config| Hasher { salt: config.salt }, options)
        .await?;
    assert_eq!(hashers.members().len(), 2);
    println!(
        "deployed {} hashers with shared salt={salt:#x}",
        hashers.members().len()
    );
    // let source_deployment = vertx.deploy(|| Source);
    // let source_result = source_deployment.await;
    // source_result?;
    vertx.deploy(|| Source).await?;

    // let collected_result = collected.await;
    // let mut results = collected_result.map_err(|_| support::channel_closed("collector output"))?;
    let mut results = collected
        .await
        .map_err(|_| support::channel_closed("collector output"))?;
    results.sort_unstable_by_key(|result| result.seed);
    let expected = SEEDS.map(|seed| HashResult {
        seed,
        checksum: checksum(seed ^ salt),
    });
    assert_eq!(results, expected);
    println!("collected: {results:?}");
    // let stopping = hashers.stop();
    // stopping.await
    hashers.stop().await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(2)
        .worker_threads(2)
        .build()?;
    // let scenario = run(&vertx);
    // let run_and_close = support::run_and_close(&vertx, scenario);
    // let outcome = run_and_close.await;
    // outcome?;
    support::run_and_close(&vertx, run(&vertx)).await?;
    println!("close={}", vertx.diagnostics().close_stage);
    Ok(())
}
