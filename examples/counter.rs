//! 用一个任务独占计数器，按收件顺序修改和读取。
//! cargo run --example counter

use vertx_rs::{
    EventLoopContext, Result, StopContext, Verticle, VertxError, VertxRuntime,
    eventbus::{Receiver, Request, RequestAddress},
    task::JoinHandle,
};

enum Command {
    Add(u64),
    Read,
}

const COUNT: RequestAddress<Command, u64> = RequestAddress::new("count");

async fn count(mut inbox: Receiver<Request<Command, u64>>) -> Result<()> {
    let mut value = 0;
    while let Some(request) = inbox.recv().await? {
        if let Command::Add(n) = request.body() {
            value += n;
        }
        // 调用方可能已经超时，继续处理下一条命令。
        match request.reply(value) {
            Ok(()) | Err(VertxError::ReplyClosed) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[derive(Default)]
struct Counter {
    task: Option<JoinHandle<Result<()>>>,
}

impl Verticle for Counter {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let inbox = ctx.vertx().event_bus().subscribe_requests(&COUNT)?;
        self.task = Some(ctx.spawn(count(inbox))?);
        Ok(())
    }

    async fn stop(&mut self, _ctx: &StopContext) -> Result<()> {
        // 框架在 stop 前关闭邮箱，消费循环随之退出。在这里取回任务结果。
        if let Some(task) = self.task.take() {
            task.await??;
        }
        Ok(())
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::try_new()?;
    runtime
        .run(async |vertx| {
            let deployment = vertx.deploy(Counter::default()).await?;
            let event_bus = vertx.event_bus();
            let first = event_bus.request(&COUNT, Command::Add(3)).await?;
            let second = event_bus.request(&COUNT, Command::Add(4)).await?;
            let total = event_bus.request(&COUNT, Command::Read).await?;
            assert_eq!((first, second, total), (3, 7, 7));
            println!("Add(3) -> {first}, Add(4) -> {second}, Read -> {total}");
            deployment.stop().await
        })
        .await
}
