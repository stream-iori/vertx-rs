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

async fn supervise(mut requests: Receiver<Message<Report>>) -> Result<()> {
    let mut ticks = time::interval(Duration::from_millis(10));
    ticks.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut count = 0;
    let mut pending = None;

    loop {
        tokio::select! {
            biased;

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
            .deployer().name("reports").start(async move |ctx| {
                let requests = event_bus.subscribe(&REPORT)?;
                ctx.spawn_critical("ticks", move |ready| async move {
                    ready.mark_ready()?;
                    supervise(requests).await
                })?;
                Ok(())
            })
            .await?;
        deployment.wait_service_ready().await?;

        let (send, report) = oneshot::channel();
        vertx.event_bus().send(&REPORT, send).await?;
        let tick = tokio::select! {
            tick = report => tick.map_err(|_| support::channel_closed("report"))?,
            exit = deployment.wait_service_exit() => return Err(vertx_rs::VertxError::ServiceFailed(exit?)),
        };
        assert!(tick > 0);
        println!("收到请求后，在第 {tick} 个节拍回复");
        deployment.stop().await
    })
    .await
}
