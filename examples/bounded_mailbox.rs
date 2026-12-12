//! 用容量为 1 的邮箱观察 send 等空位和 publish 跳过满邮箱。
//! cargo run --example bounded_mailbox
mod support;

use std::sync::Arc;
use support::batch::Batch;
use vertx_rs::{
    Result, Verticle, Vertx, VertxRuntime, eventbus::ConsumerOptions, eventbus::MessageAddress,
    eventbus::RequestAddress,
};

const MAILBOX: MessageAddress<u32> = MessageAddress::new("mailbox");
const WAIT_FOR_RELEASE: RequestAddress<(), Vec<()>> = RequestAddress::new("mailbox.wait");
const RELEASE: RequestAddress<(), ()> = RequestAddress::new("mailbox.release");
const OBSERVED: RequestAddress<(), Vec<u32>> = RequestAddress::new("mailbox.observed");

struct Mailbox;

impl Verticle for Mailbox {
    async fn start(&mut self, vertx: &vertx_rs::LocalContext) -> Result<()> {
        let bus = vertx.event_bus();
        let gate = Arc::new(Batch::new(1));
        let waiting = gate.clone();
        vertx
            .request_consumer(&WAIT_FOR_RELEASE)?
            .handler(move |request| waiting.collect(request.into_parts().2))?;
        vertx.request_consumer(&RELEASE)?.handler(move |request| {
            gate.record(())?;
            support::ignore_late_reply(request.reply(()))
        })?;

        let observed = Arc::new(Batch::new(3));
        let messages = observed.clone();
        vertx
            .request_consumer(&OBSERVED)?
            .handler(move |request| messages.collect(request.into_parts().2))?;
        vertx
            .consumer_with(
                &MAILBOX,
                ConsumerOptions::new()
                    .with_capacity(1)
                    .with_max_in_flight(1),
            )?
            .handler(move |message| {
                let bus = bus.clone();
                let observed = observed.clone();
                async move {
                    let value = message.into_body();
                    observed.record(value)?;
                    if value == 0 {
                        bus.request(&WAIT_FOR_RELEASE, ()).await?;
                    }
                    Ok(())
                }
            })?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    vertx.deploy(Mailbox).await?;
    let bus = vertx.event_bus();

    // 消息 0 出队后，消息 1 才能占住唯一的邮箱位置。
    bus.send(&MAILBOX, 0).await?;
    bus.send(&MAILBOX, 1).await?;

    let report = bus.publish(&MAILBOX, 99)?;
    assert_eq!(report.enqueued, 0);
    assert_eq!(report.dropped, 1);
    println!("publish: dropped one full-queue delivery");

    let send_message_2 = bus.send(&MAILBOX, 2);
    let check_waiting_and_resume = async {
        let waiting_senders = vertx.diagnostics().waiting_senders;
        assert_eq!(waiting_senders, 1);
        println!("send: waiting_senders={waiting_senders}");
        bus.request(&RELEASE, ()).await
    };
    // 先推进消息 2 的发送，再观察排队并放行消息 0。
    tokio::try_join!(biased; send_message_2, check_waiting_and_resume)?;

    assert_eq!(bus.request(&OBSERVED, ()).await?, [0, 1, 2]);
    println!("after resume, received [1, 2]");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let mut runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()?;
    support::run_and_close(&mut runtime, run).await
}
