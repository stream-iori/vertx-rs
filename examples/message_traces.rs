//! 应用负责消费观测批次，业务发送不等待导出。
//! cargo run --example message_traces

mod support;

use std::num::NonZeroU32;
use tokio::sync::oneshot;
use vertx_rs::{
    Result, Vertx, VertxRuntime,
    eventbus::{MessageAddress, MessageObservationMode},
};

const INPUT: MessageAddress<usize> = MessageAddress::new("readings");
const COUNT: usize = 4096;

async fn run(vertx: &Vertx) -> Result<()> {
    let (finish, done) = oneshot::channel();
    let event_bus = vertx.event_bus();
    let deployment = vertx
        .deployer()
        .start(async move |_| {
            let mut finish = Some(finish);
            let mut next = 0;
            event_bus.on_message(&INPUT, move |message| {
                assert_eq!(message.into_body(), next);
                next += 1;
                if next == COUNT {
                    let _ = finish.take().expect("只通知一次").send(());
                }
                Ok(())
            })?;
            Ok(())
        })
        .await?;

    let sender = vertx.event_bus().sender(&INPUT);
    for value in 0..COUNT {
        sender.send(value).await?;
    }
    done.await
        .map_err(|_| support::channel_closed("readings"))?;
    deployment.stop().await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let mut runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .message_observation(MessageObservationMode::Sampled {
            every: NonZeroU32::new(1024).unwrap(),
        })
        .build()?;
    // 导出任务由应用持有，实例关闭后再等它读完剩余批次。
    let mut traces = runtime
        .take_message_observer()
        .expect("已启用采样，读取端只能取一次");
    let exporter = tokio::spawn(async move {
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
    });

    let result = support::run_and_close(&mut runtime, run).await;
    let exported = exporter.await.expect("trace reader failed");
    println!(
        "exported={exported} lost={}",
        runtime
            .vertx()
            .diagnostics_snapshot()
            .dropped_message_observations
    );
    result
}
