//! 对照业务拒绝、普通 Err 和 panic，演示订阅、部署与实例的异常回调。
//! cargo run --example error_handling
//! 预期会出现 panic hook 输出和错误日志，但消费者继续运行，程序最终退出成功。
mod support;
use tokio::sync::mpsc;
use vertx_rs::{
    ExecutionInfo, IncomingRequest, RequestAddress, Result, Verticle, Vertx, VertxError,
};

const SERVICE: RequestAddress<Command, String> = RequestAddress::new("service");
const FALLBACK: RequestAddress<Command, String> = RequestAddress::new("service.fallback");

#[derive(Clone, Copy)]
enum Command {
    Reject,
    Error,
    Panic,
    Health,
}

async fn handle(request: IncomingRequest<Command, String>) -> Result<()> {
    let reply = match *request.body() {
        Command::Reject => request.fail(409, "business rejected"),
        Command::Error => return Err(VertxError::Other("message processing error".into())),
        Command::Panic => panic!("expected message processing panic"),
        Command::Health => request.reply("healthy".to_owned()),
    };
    support::ignore_late_reply(reply)
}

struct Service {
    reports: mpsc::UnboundedSender<(&'static str, &'static str)>,
}
impl Verticle for Service {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let bus = vertx.event_bus();
        let mut consumer = bus.consumer(&SERVICE)?;
        let reports = self.reports.clone();
        consumer.set_exception_handler(move |error| {
            assert!(ExecutionInfo::current().is_some());
            let _ = reports.send(("subscription", error.kind()));
        });
        consumer.handler(handle)?;
        bus.consumer(&FALLBACK)?.handler(handle)?;
        Ok(())
    }
}
async fn run(vx: &Vertx) -> Result<()> {
    let (events, mut received) = mpsc::unbounded_channel();
    let global = events.clone();
    vx.set_exception_handler(move |error| {
        assert!(ExecutionInfo::current().is_some());
        let _ = global.send(("global", error.kind()));
    })?;
    let reports = events.clone();
    let group = vx.deploy(move || Service { reports }).await?;
    let deployment = group.single_member().expect("deploy starts one member");
    deployment.set_exception_handler(move |error| {
        assert!(ExecutionInfo::current().is_some());
        let _ = events.send(("deployment", error.kind()));
    })?;
    let bus = vx.event_bus();
    let rejection = bus.request(&SERVICE, Command::Reject).await;
    assert!(matches!(
        rejection,
        Err(VertxError::RecipientFailure { code: 409, .. })
    ));
    let healthy = bus.request(&SERVICE, Command::Health).await?;
    assert_eq!(healthy, "healthy");
    assert!(matches!(
        received.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    println!("business rejection: RecipientFailure; no exception hook");

    let error = bus.request(&SERVICE, Command::Error).await;
    assert!(matches!(error, Err(VertxError::ReplyClosed)));
    assert_eq!(received.recv().await, Some(("subscription", "other")));
    println!("message error reached subscription hook");
    let error = bus.request(&FALLBACK, Command::Error).await;
    assert!(matches!(error, Err(VertxError::ReplyClosed)));
    assert_eq!(received.recv().await, Some(("deployment", "other")));
    println!("message error reached deployment hook");
    deployment.clear_exception_handler()?;
    let panic = bus.request(&FALLBACK, Command::Panic).await;
    assert!(matches!(panic, Err(VertxError::ReplyClosed)));
    assert_eq!(received.recv().await, Some(("global", "panic")));
    println!("message panic reached instance hook");
    let healthy = bus.request(&FALLBACK, Command::Health).await?;
    assert_eq!(healthy, "healthy");
    assert!(matches!(
        received.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    println!("consumer recovered; each exception reported once");
    Ok(())
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()?;
    let outcome = support::bounded(run(&vx)).await;
    support::finish(&vx, outcome).await
}
