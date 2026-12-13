//! 同一个循环等待消息、时钟和部署停止信号。
//! cargo run --example supervisor

mod support;

use std::time::Duration;
use tokio::{sync::oneshot, time};
use vertx_rs::{
    Result, VertxRuntime,
    eventbus::{Message, MessageAddress, Receiver},
};

type Report = oneshot::Sender<u32>;
const REPORT: MessageAddress<Report> = MessageAddress::new("report");

async fn supervise(
    mut requests: Receiver<Message<Report>>,
    stop: impl Future<Output = ()>,
) -> Result<()> {
    tokio::pin!(stop);
    let mut ticks = time::interval(Duration::from_millis(10));
    ticks.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut count = 0;
    let mut pending = None;

    loop {
        tokio::select! {
            biased;
            _ = &mut stop => break,
            // 每次只保留一个请求，其余请求留在有界邮箱里。
            message = requests.recv(), if pending.is_none() => {
                let Some(message) = message? else { break };
                pending = Some(message.into_body());
            }
            _ = ticks.tick() => {
                count += 1;
                if let Some(reply_sender) = pending.take() {
                    let _ = reply_sender.send(count);
                }
            }
        }
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let mut runtime = VertxRuntime::try_new()?;
    support::run_and_close(&mut runtime, async |vertx| {
        let event_bus = vertx.event_bus();
        let deployment = vertx
            .deploy_with_start(async move |ctx| {
                let requests = event_bus.subscribe(&REPORT)?;
                let stop = ctx.wait_for_stop_signal();
                ctx.spawn(async move {
                    if let Err(error) = supervise(requests, stop).await {
                        tracing::error!(%error, "监控任务退出");
                    }
                })?;
                Ok(())
            })
            .await?;

        let (send, report) = oneshot::channel();
        vertx.event_bus().send(&REPORT, send).await?;
        let tick = report
            .await
            .map_err(|_| support::channel_closed("report"))?;
        assert!(tick > 0);
        println!("收到请求后，在第 {tick} 个节拍回复");
        deployment.stop().await
    })
    .await
}
