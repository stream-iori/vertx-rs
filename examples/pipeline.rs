//! Source → 两个 Hasher → Worker Collector。容量为 1 的队列把背压传回上游。
//! cargo run --example pipeline
mod support;

use std::num::NonZeroUsize;
use tokio::sync::oneshot;
use vertx_rs::{
    ConsumerOptions, DeploymentOptions, MessageAddress, Result, Verticle, Vertx, VertxError,
    WorkerVerticle, pipe_to,
};

const HASH: MessageAddress<u64> = MessageAddress::new("hash");
const RESULTS: MessageAddress<(u64, u64)> = MessageAddress::new("results");
const SEEDS: [u64; 5] = [1, 2, 3, 4, 5];

struct Source;
impl Verticle for Source {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let bus = vertx.event_bus();
        let source = futures::stream::iter(SEEDS.into_iter().map(Ok));
        vertx.spawn_local(pipe_to(source, bus.sink(&HASH)?))?;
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
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let salt = self.salt;
        let bus = vertx.event_bus();
        let task_vertx = vertx.clone();
        bus.consumer_with(&HASH, ConsumerOptions::new().with_capacity(1))?
            .handler(move |env| {
                let vertx = task_vertx.clone();
                async move {
                    let seed = env.into_body();
                    // 同步计算交给 Worker。结果队列满时等待，暂停读取下一个 seed。
                    let hash = vertx
                        .execute_blocking(move || Ok(checksum(seed ^ salt)))
                        .await?;
                    vertx.event_bus().send(&RESULTS, (seed, hash)).await
                }
            })?;
        Ok(())
    }
}
struct Collector {
    done: Option<oneshot::Sender<Vec<(u64, u64)>>>,
}
impl WorkerVerticle for Collector {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let mut done = self.done.take();
        let mut results = Vec::with_capacity(SEEDS.len());
        vertx
            .event_bus()
            .consumer_with(&RESULTS, ConsumerOptions::new().with_capacity(1))?
            .handler(move |message| {
                if done.is_some() {
                    results.push(message.into_body());
                    if results.len() == SEEDS.len() {
                        let done = done.take().expect("batch still collecting");
                        done.send(std::mem::take(&mut results)).ok();
                    }
                }
                std::future::ready(Ok(()))
            })?;
        Ok(())
    }
}
async fn run(vertx: &Vertx) -> Result<()> {
    // 从下游向上游启动，确保发送时接收方已经登记。
    let (done, collected) = oneshot::channel();
    vertx
        .deploy_worker(|| Collector { done: Some(done) })
        .await?;
    let config = HashConfig { salt: 0x5a5a };
    let salt = config.salt;
    let hashers = vertx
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
    vertx.deploy(|| Source).await?;
    let mut results = collected
        .await
        .map_err(|_| VertxError::Other("collector ended before receiving all results".into()))?;
    results.sort_unstable();
    assert_eq!(results, SEEDS.map(|seed| (seed, checksum(seed ^ salt))));
    println!("collected: {results:?}");
    hashers.stop().await?;
    Ok(())
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(2)
        .worker_threads(2)
        .build()?;
    let outcome = support::bounded(run(&vertx)).await;
    support::finish(&vertx, outcome).await?;
    println!("close={}", vertx.diagnostics().close_stage);
    Ok(())
}
