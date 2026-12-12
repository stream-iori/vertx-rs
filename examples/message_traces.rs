//! 应用负责消费观测批次，业务发送不等待导出。
//! cargo run --example message_traces
mod support;

use std::num::NonZeroU32;
use tokio::sync::oneshot;
use vertx_rs::{
    Result, Verticle, Vertx, VertxRuntime, eventbus::MessageAddress, eventbus::MessageTracing,
};

const INPUT: MessageAddress<usize> = MessageAddress::new("readings");
const COUNT: usize = 4096;

struct Readings(Option<oneshot::Sender<()>>);

impl Verticle for Readings {
    async fn start(&mut self, vx: &vertx_rs::LocalContext) -> Result<()> {
        let mut done = self.0.take();
        let mut next = 0;
        vx.consumer(&INPUT)?.handler(move |message| {
            assert_eq!(message.into_body(), next);
            next += 1;
            if next == COUNT {
                let _ = done.take().unwrap().send(());
            }
            Ok(())
        })?;
        Ok(())
    }
}

async fn run(vx: &Vertx) -> Result<()> {
    let (finish, done) = oneshot::channel();
    let group = vx.deploy(Readings(Some(finish))).await?;
    let sender = vx.event_bus().sender(&INPUT);
    for value in 0..COUNT {
        sender.send(value).await?;
    }
    done.await
        .map_err(|_| support::channel_closed("readings"))?;
    group.stop().await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let mut runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .message_tracing(MessageTracing::Sampled {
            every: NonZeroU32::new(1024).unwrap(),
        })
        .build()?;
    let mut traces = runtime.take_message_traces().unwrap();
    let exporter = tokio::spawn(async move {
        let mut count = 0;
        while let Some(batch) = traces.recv().await {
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
        runtime.vertx().diagnostics().dropped_message_traces
    );
    result
}
