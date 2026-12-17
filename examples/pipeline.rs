//! 应用 → 两个 Hasher → Worker 收集结果。每个邮箱只有一个空位。
//! cargo run --example pipeline

mod support;

use tokio::sync::oneshot;
use vertx_rs::{
    ContextHandle, EventLoopContext, Result, Verticle, Vertx,
    eventbus::{Message, MessageAddress, Receiver},
};

const SEEDS: [u64; 5] = [1, 2, 3, 4, 5];
const HASH: MessageAddress<u64> = MessageAddress::new("hash");
const RESULTS: MessageAddress<HashResult> = MessageAddress::new("results");

#[derive(Debug, PartialEq, Eq)]
struct HashResult {
    seed: u64,
    checksum: u64,
}

struct Hasher {
    salt: u64,
}

impl Verticle for Hasher {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let salt = self.salt;
        let event_bus = ctx.vertx().event_bus();
        let results = event_bus.sender(&RESULTS);

        event_bus
            .consumer(&HASH)?
            .queue_capacity(1)
            .register(move |message| {
                let results = results.clone();
                async move {
                    let seed = message.into_body();
                    let checksum = ContextHandle::try_current()?
                        .spawn_blocking(move || checksum(seed ^ salt))?
                        .await?;

                    // 结果邮箱满时暂停这个回调，上游也会逐步感受到背压。
                    results.send(HashResult { seed, checksum }).await
                }
            })?;
        Ok(())
    }
}

fn checksum(seed: u64) -> u64 {
    (0..100_000u64).fold(seed, |hash, value| {
        hash.rotate_left(5).wrapping_add(value ^ seed)
    })
}

async fn collect(mut inbox: Receiver<Message<HashResult>>) -> Result<Vec<HashResult>> {
    let mut results = Vec::new();
    for _ in SEEDS {
        let message = inbox
            .recv()
            .await?
            .ok_or_else(|| support::channel_closed("results"))?;
        results.push(message.into_body());
    }
    Ok(results)
}

async fn run(vertx: &Vertx) -> Result<()> {
    // 1. 先在 Worker 上注册结果邮箱。收齐后只向应用交回一次结果。
    let (done, collected) = oneshot::channel();
    vertx
        .deployer()
        .start_worker(async move |ctx| {
            let inbox = ctx
                .vertx()
                .event_bus()
                .receiver_with_capacity(&RESULTS, 1)?;
            ctx.spawn(async move {
                let _ = done.send(collect(inbox).await);
            })?;
            Ok(())
        })
        .await?;

    // 2. 两个 Hasher 轮流接收同一地址上的消息。
    let salt = 0x5a5a;
    let group = vertx
        .deployer()
        .deploy_many(2, move |_| Hasher { salt })
        .await?;
    println!("已部署 {} 个 Hasher，salt={salt:#x}", group.members().len());

    // 3. 应用逐条发送。满邮箱会让发送方等待。
    let sender = vertx.event_bus().sender(&HASH);
    for seed in SEEDS {
        sender.send(seed).await?;
    }

    // 4. 两个 Hasher 的完成顺序不固定，按输入排序后检查结果。
    let mut results = collected
        .await
        .map_err(|_| support::channel_closed("collector"))??;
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
    let vertx = Vertx::builder()
        .event_loop_threads(2)
        .worker_threads(2)
        .build()?;
    support::run_and_close(&vertx, run).await?;
    println!("close={}", vertx.diagnostics_snapshot().close_stage);
    Ok(())
}
