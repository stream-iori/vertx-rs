//! 比较主动拒绝请求和处理器自身出错。两种情况下都可以继续收件。
//! cargo run --example error_handling

use tokio::sync::mpsc;
use vertx_rs::eventbus::{Request, RequestAddress};
use vertx_rs::{EventLoopContext, Result, Verticle, Vertx, VertxError};

const READ: RequestAddress<i32, i32> = RequestAddress::new("read");

fn read(request: Request<i32, i32>) -> Result<()> {
    match *request.body() {
        n if n < 0 => request.fail(400, "编号不能为负数"),
        0 => Err(VertxError::other("传感器故障")),
        value => request.reply(value),
    }
}

struct Sensor {
    report: mpsc::Sender<VertxError>,
}

impl Verticle for Sensor {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let report = self.report.clone();
        ctx.set_exception_handler(move |event| {
            let _ = report.try_send(event.error.clone());
        })?;
        let event_bus = ctx.vertx().event_bus();
        event_bus.consumer(&READ)?.register(read)?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    // 回调只负责通知，应用负责读取和打印异常。
    let (report, mut errors) = mpsc::channel(1);
    vertx.deploy(Sensor { report }).await?;

    let reader = vertx.event_bus().requester(&READ);
    let rejected = reader.request(-1).await;
    assert!(matches!(
        rejected,
        Err(VertxError::RequestRejected { code: 400, .. })
    ));
    assert!(errors.try_recv().is_err());
    println!("编号无效，调用方收到 400");

    let failed = reader.request(0).await;
    assert!(matches!(failed, Err(VertxError::ReplyClosed)));
    let error = errors.recv().await.expect("Context 已上报异常");
    println!("处理器出错，Context 收到 {error}，调用方收到 ReplyClosed");
    if let Some(trace) = error.trace() {
        println!("{trace}");
    }

    let value = reader.request(42).await?;
    assert_eq!(value, 42);
    println!("下一条请求仍能收到 {value}");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
