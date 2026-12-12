//! 同一控制循环等待消息、时钟与部署停止信号。
//! cargo run --example supervisor
mod support;

use std::time::Duration;
use tokio::{sync::oneshot, time};
use vertx_rs::{Result, Verticle, Vertx, VertxRuntime, eventbus::MessageAddress};

const REPORT: MessageAddress<oneshot::Sender<u32>> = MessageAddress::new("report");

struct Supervisor;

impl Verticle for Supervisor {
    async fn start(&mut self, vx: &vertx_rs::LocalContext) -> Result<()> {
        let mut requests = vx.subscribe(&REPORT)?;
        let stop = vx.stopping();
        vx.spawn(async move {
            let result: Result<()> = async {
                tokio::pin!(stop);
                let mut ticks = time::interval(Duration::from_millis(10));
                ticks.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
                let mut count = 0;
                let mut pending = None;
                loop {
                    tokio::select! {
                        biased;
                        _ = &mut stop => break,
                        msg = requests.recv(), if pending.is_none() => match msg? {
                            Some(msg) => pending = Some(msg.into_body()),
                            None => break,
                        },
                        _ = ticks.tick() => {
                            count += 1;
                            if let Some(reply) = pending.take() {
                                let _ = reply.send(count);
                            }
                        }
                    }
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
    let group = vx.deploy(Supervisor).await?;
    let (send, report) = oneshot::channel();
    vx.event_bus().send(&REPORT, send).await?;
    assert!(
        report
            .await
            .map_err(|_| support::channel_closed("report"))?
            > 0
    );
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
