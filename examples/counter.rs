//! 一个任务独占计数器，按收件顺序修改和读取。
//! cargo run --example counter
mod support;

use vertx_rs::{Result, Verticle, Vertx, VertxRuntime, eventbus::RequestAddress};

enum Command {
    Add(u64),
    Read,
}
const COUNT: RequestAddress<Command, u64> = RequestAddress::new("count");

struct Counter;

impl Verticle for Counter {
    async fn start(&mut self, vx: &vertx_rs::LocalContext) -> Result<()> {
        let mut inbox = vx.serve(&COUNT)?;
        vx.spawn(async move {
            let result: Result<()> = async {
                let mut count = 0;
                while let Some(request) = inbox.recv().await? {
                    if let Command::Add(n) = request.body() {
                        count += n;
                    }
                    support::ignore_late_reply(request.reply(count))?;
                }
                Ok(())
            }
            .await;
            if let Err(error) = result {
                eprintln!("{error}");
            }
        })?;
        Ok(())
    }
}

async fn run(vx: &Vertx) -> Result<()> {
    let group = vx.deploy(Counter).await?;
    let bus = vx.event_bus();
    assert_eq!(bus.request(&COUNT, Command::Add(3)).await?, 3);
    assert_eq!(bus.request(&COUNT, Command::Add(4)).await?, 7);
    assert_eq!(bus.request(&COUNT, Command::Read).await?, 7);
    group.stop().await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let mut runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    support::run_and_close(&mut runtime, run).await
}
