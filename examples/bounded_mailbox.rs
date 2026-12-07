//! 用容量为 1 的邮箱观察 send 等空位和 publish 跳过满邮箱。
//! cargo run --example bounded_mailbox
mod support;

use std::sync::Arc;
use tokio::sync::{Notify, mpsc};
use vertx_rs::{ConsumerOptions, MessageAddress, Result, Verticle, Vertx};

const MAILBOX: MessageAddress<u32> = MessageAddress::new("mailbox");

struct Mailbox {
    resume_message_0: Arc<Notify>,
    message_started_sender: mpsc::UnboundedSender<u32>,
}

impl Verticle for Mailbox {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let resume_message_0 = self.resume_message_0.clone();
        let message_started_sender = self.message_started_sender.clone();
        let bus = vertx.event_bus();
        let inbox = bus.consumer_with(
            &MAILBOX,
            ConsumerOptions::new()
                .with_capacity(1)
                .with_max_in_flight(1),
        )?;
        inbox.processor(move |message: vertx_rs::Envelope<_>| {
            handle_message(
                message.into_body(),
                resume_message_0.clone(),
                message_started_sender.clone(),
            )
        })?;
        Ok(())
    }
}

async fn handle_message(
    value: u32,
    resume_message_0: Arc<Notify>,
    message_started_sender: mpsc::UnboundedSender<u32>,
) -> Result<()> {
    message_started_sender
        .send(value)
        .map_err(|_| support::channel_closed("started messages"))?;
    // 只暂停消息 0 的回调，让下一条消息留在邮箱里。
    if value == 0 {
        // let waiting_to_resume = resume_message_0.notified();
        // waiting_to_resume.await;
        resume_message_0.notified().await;
    }
    Ok(())
}

async fn run(vertx: &Vertx) -> Result<()> {
    let resume_message_0 = Arc::new(Notify::new());
    let (message_started_sender, mut message_started_receiver) = mpsc::unbounded_channel();

    let mailbox = Mailbox {
        resume_message_0: resume_message_0.clone(),
        message_started_sender,
    };
    // let deployment = vertx.deploy(mailbox);
    // let deployment_result = deployment.await;
    // deployment_result?;
    vertx.deploy(mailbox).await?;

    let bus = vertx.event_bus();

    // 消息 0 占住串行回调，消息 1 填满唯一的邮箱位置。
    // let sending_first = bus.send(&MAILBOX, 0);
    // let first_send_result = sending_first.await;
    // first_send_result?;
    bus.send(&MAILBOX, 0).await?;
    // let receiving = message_started_receiver.recv();
    // let started_message = receiving.await;
    // assert_eq!(started_message, Some(0));
    assert_eq!(message_started_receiver.recv().await, Some(0));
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
        resume_message_0.notify_one();
        Ok(())
    };
    // biased 先推进消息 2 的发送，再检查它是否在等空位并放行消息 0。
    // let joined = tokio::try_join!(biased; send_message_2, check_waiting_and_resume);
    // joined?;
    tokio::try_join!(biased; send_message_2, check_waiting_and_resume)?;

    assert_eq!(message_started_receiver.recv().await, Some(1));
    assert_eq!(message_started_receiver.recv().await, Some(2));
    println!("after resume, received [1, 2]");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()?;
    // let scenario = run(&vertx);
    // let run_and_close = support::run_and_close(&vertx, scenario);
    // run_and_close.await
    support::run_and_close(&vertx, run(&vertx)).await
}
