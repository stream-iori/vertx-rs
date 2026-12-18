//! 应用负责消费观测批次，业务发送不等待导出。
//! cargo run --example message_traces

mod support;

use std::num::NonZeroU32;
use tokio::sync::oneshot;
use vertx_rs::{
    EventLoopContext, Result, Verticle, Vertx,
    eventbus::{MessageAddress, MessageObservationMode, MessageObservationReceiver},
};

const INPUT: MessageAddress<usize> = MessageAddress::new("readings");
const COUNT: usize = 4096;

struct Readings {
    finish: Option<oneshot::Sender<()>>,
}

impl Verticle for Readings {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let mut finish = self.finish.take();
        let event_bus = ctx.vertx().event_bus();
        event_bus.consumer(&INPUT)?.register(move |message| {
            // 收到最后一个读数才通知应用，避免提前停止部署。
            if message.into_body() == COUNT {
                let _ = finish.take().expect("只通知一次").send(());
            }
            Ok(())
        })?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    let (finish, done) = oneshot::channel();
    let deployment = vertx
        .deploy(Readings {
            finish: Some(finish),
        })
        .await?;

    let sender = vertx.event_bus().sender(&INPUT);
    for value in 1..=COUNT {
        sender.send(value).await?;
    }
    done.await.expect("处理器已收到最后一条读数");
    deployment.stop().await
}

async fn export(mut traces: MessageObservationReceiver) -> usize {
    let mut count = 0;
    while let Some(batch) = traces.recv_batch().await {
        count += batch.len();
        for record in batch {
            println!(
                "{} #{} {:?}",
                record.address, record.message_id, record.stage
            );
        }
    }
    count
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .message_observation(MessageObservationMode::Sampled {
            every: NonZeroU32::new(1024).unwrap(),
        })
        .build()?;
    // 导出任务由应用持有，实例关闭后再等它读完剩余批次。
    let traces = vertx
        .take_message_observer()
        .expect("已启用采样，读取端只能取一次");
    let exporter = tokio::spawn(export(traces));

    let result = support::run_and_close(&vertx, run).await;
    let exported = exporter.await.expect("trace reader failed");
    println!(
        "exported={exported} lost={}",
        vertx.diagnostics_snapshot().dropped_message_observations
    );
    result
}
