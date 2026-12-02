//! 用容量为 1 的邮箱观察满队列时 try_send、send 和 publish 的行为。
//! cargo run --example bounded_mailbox
mod support;

use tokio::sync::{mpsc, oneshot};
use vertx_rs::{
    ConsumerOptions, MessageAddress, PublishReport, Result, Verticle, Vertx, VertxError,
};

const MAILBOX: MessageAddress<u32> = MessageAddress::new("mailbox");

struct MailboxControls {
    first_started: oneshot::Receiver<()>,
    resume: oneshot::Sender<()>,
    received: mpsc::UnboundedReceiver<u32>,
}

struct FirstMessagePause {
    notify_start: oneshot::Sender<()>,
    wait_for_resume: oneshot::Receiver<()>,
}

impl FirstMessagePause {
    async fn wait(self) -> Result<()> {
        self.notify_start
            .send(())
            .map_err(|_| support::channel_closed("start"))?;
        // let resume_result = self.wait_for_resume.await;
        // resume_result.map_err(|_| support::channel_closed("resume"))
        self.wait_for_resume
            .await
            .map_err(|_| support::channel_closed("resume"))
    }
}

struct Mailbox {
    pause_first: Option<FirstMessagePause>,
    record: mpsc::UnboundedSender<u32>,
}

impl Verticle for Mailbox {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let mut pause_first = self.pause_first.take();
        let record = self.record.clone();
        let bus = vertx.event_bus();
        let inbox = bus.consumer_with(&MAILBOX, ConsumerOptions::new().with_capacity(1))?;
        inbox.processor(move |message| {
            let pause = pause_first.take();
            let record = record.clone();
            async move {
                if let Some(pause) = pause {
                    // let waiting = pause.wait();
                    // waiting.await
                    pause.wait().await
                } else {
                    record
                        .send(message.into_body())
                        .map_err(|_| support::channel_closed("received values"))
                }
            }
        })?;
        Ok(())
    }
}

async fn start_mailbox(vertx: &Vertx) -> Result<MailboxControls> {
    let (notify_start, first_started) = oneshot::channel();
    let (resume, wait_for_resume) = oneshot::channel();
    let (record, received) = mpsc::unbounded_channel();

    let mailbox = Mailbox {
        pause_first: Some(FirstMessagePause {
            notify_start,
            wait_for_resume,
        }),
        record,
    };
    // let deployment = vertx.deploy(|| mailbox);
    // let deployment_result = deployment.await;
    // deployment_result?;
    vertx.deploy(|| mailbox).await?;

    Ok(MailboxControls {
        first_started,
        resume,
        received,
    })
}

async fn run(vertx: &Vertx) -> Result<()> {
    // let startup = start_mailbox(vertx);
    // let startup_result = startup.await;
    // let controls = startup_result?;
    let controls = start_mailbox(vertx).await?;
    let MailboxControls {
        first_started,
        resume,
        mut received,
    } = controls;
    let bus = vertx.event_bus();

    // 消息 0 占住串行回调，消息 1 填满唯一的邮箱位置。
    // let first_send = bus.send(&MAILBOX, 0);
    // let first_send_result = first_send.await;
    // first_send_result?;
    bus.send(&MAILBOX, 0).await?;
    // let start_result = first_started.await;
    // start_result.map_err(|_| support::channel_closed("start"))?;
    first_started
        .await
        .map_err(|_| support::channel_closed("start"))?;
    bus.try_send(&MAILBOX, 1)?;

    assert!(matches!(
        bus.try_send(&MAILBOX, 2),
        Err(VertxError::QueueFull(_))
    ));
    println!("try_send: QueueFull");

    let mut send = std::pin::pin!(bus.send(&MAILBOX, 3));
    assert!(futures::poll!(send.as_mut()).is_pending());
    assert_eq!(vertx.diagnostics().waiting_senders, 1);
    println!("send: Pending; waiting_senders=1");

    let report = bus.publish(&MAILBOX, 99)?;
    assert_eq!(
        report,
        PublishReport {
            enqueued: 0,
            dropped: 1
        }
    );
    println!("publish: dropped one full-queue delivery");

    resume
        .send(())
        .map_err(|_| support::channel_closed("resume"))?;
    // let send_result = send.await;
    // send_result?;
    send.await?;
    // let first_receive = received.recv();
    // let first_value = first_receive.await;
    // assert_eq!(first_value, Some(1));
    assert_eq!(received.recv().await, Some(1));
    // let second_receive = received.recv();
    // let second_value = second_receive.await;
    // assert_eq!(second_value, Some(3));
    assert_eq!(received.recv().await, Some(3));
    assert_eq!(vertx.diagnostics().waiting_senders, 0);
    assert_eq!(vertx.diagnostics().queued_messages, 0);
    println!("received [1, 3]; send completed after capacity was freed");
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
