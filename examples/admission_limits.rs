//! 一个消费者一次处理一份文件，邮箱还能排队一份。继续指令走独立邮箱。
//! cargo run --example admission_limits

use vertx_rs::eventbus::{EventBus, MessageAddress, TrySendError};
use vertx_rs::{Result, Vertx};

const FILES: MessageAddress<u32> = MessageAddress::new("files");
const RESUME: MessageAddress<()> = MessageAddress::new("resume");

async fn process_files(event_bus: EventBus) -> Result<()> {
    let mut files = event_bus.consumer(&FILES)?.queue_capacity(1).receiver()?;
    let mut commands = event_bus.consumer(&RESUME)?.queue_capacity(1).receiver()?;

    let producer = async {
        let sender = event_bus.sender(&FILES);
        sender.send(1).await?;
        // 文件 1 被取走后，文件 2 才能入队。
        sender.send(2).await?;
        assert!(matches!(sender.try_send(3), Err(TrySendError::Full(3))));
        println!("文件 2 排队中，拒绝文件 3");

        event_bus.send(&RESUME, ()).await
    };

    let consumer = async {
        let first = files.recv().await?.expect("文件 1");
        println!("开始处理文件 {}，等待继续指令", first.body());

        // 即使文件邮箱已满，也能从另一个邮箱收到指令。
        commands.recv().await?.expect("继续指令");
        println!("收到继续指令，完成文件 {}", first.body());

        let second = files.recv().await?.expect("文件 2");
        println!("处理文件 {}", second.body());
        Ok(())
    };

    // 两边一起推进。文件 2 要等消费者取走文件 1 才能入队。
    tokio::try_join!(producer, consumer)?;
    Ok(())
}

async fn run(vertx: &Vertx) -> Result<()> {
    // EventBus 收件箱需要在受管任务里注册。
    let task = vertx.spawn(process_files(vertx.event_bus()))?;
    task.await?
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
