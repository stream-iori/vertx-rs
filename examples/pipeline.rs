//! 输入 1..=5 → 两个 Hasher 分担工作 → Worker 计算 → 收集结果。
//! cargo run --example pipeline

mod support;

use vertx_rs::{
    ContextHandle, EventLoopContext, Result, Verticle, Vertx,
    eventbus::{EventBus, MessageAddress, Sender},
};

const SEEDS: [u64; 5] = [1, 2, 3, 4, 5];
const HASH: MessageAddress<u64> = MessageAddress::new("hash");
const RESULTS: MessageAddress<HashResult> = MessageAddress::new("results");

#[derive(Debug)]
struct HashResult {
    seed: u64,
    checksum: u64,
}

struct Hasher;

impl Verticle for Hasher {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let event_bus = ctx.vertx().event_bus();
        let results = event_bus.sender(&RESULTS);
        event_bus
            .consumer(&HASH)?
            .queue_capacity(1)
            .register(move |message| hash(message.into_body(), results.clone()))?;
        Ok(())
    }
}

fn checksum(seed: u64) -> u64 {
    (0..100_000u64).fold(seed, |hash, value| {
        hash.rotate_left(5).wrapping_add(value ^ seed)
    })
}

async fn hash(seed: u64, results: Sender<HashResult>) -> Result<()> {
    // 计算交给 Worker。结果邮箱满时，等待收件方腾出空位。
    let ctx = ContextHandle::try_current()?;
    let job = ctx.spawn_blocking(move || checksum(seed))?;
    let checksum = job.await?;
    results.send(HashResult { seed, checksum }).await
}

async fn send_seeds(sender: Sender<u64>) -> Result<()> {
    for seed in SEEDS {
        sender.send(seed).await?;
    }
    Ok(())
}

async fn process(event_bus: EventBus) -> Result<Vec<HashResult>> {
    let mut inbox = event_bus.receiver_with_capacity(&RESULTS, 1)?;
    let send = send_seeds(event_bus.sender(&HASH));
    let collect = async {
        let mut results = Vec::new();
        for _ in SEEDS {
            let message = inbox.recv().await?.expect("结果邮箱仍在接收");
            results.push(message.into_body());
        }
        Ok(results)
    };

    // 边发边收，避免双方都卡在等待邮箱空位上。
    let (_, results) = tokio::try_join!(send, collect)?;
    Ok(results)
}

async fn run(vertx: &Vertx) -> Result<()> {
    let group = vertx.deployer().deploy_many(2, |_| Hasher).await?;
    let task = vertx.spawn(process(vertx.event_bus()))?;
    let mut results = task.await??;

    // 两个实例完成的顺序不固定。
    results.sort_by_key(|result| result.seed);
    for (seed, result) in SEEDS.into_iter().zip(results) {
        assert_eq!(result.seed, seed);
        assert_eq!(result.checksum, checksum(seed));
        println!("{seed} -> {}", result.checksum);
    }
    group.stop().await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(2)
        .worker_threads(2)
        .build()?;
    support::run_and_close(&vertx, run).await?;
    println!("close={}", vertx.diagnostics_snapshot().close_stage);
    Ok(())
}
