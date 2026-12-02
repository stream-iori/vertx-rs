//! 对照业务拒绝、普通 Err 和 panic，演示订阅、部署与实例的异常回调。
//! cargo run --example error_handling
//! 预期会出现 panic hook 输出和错误日志，但消费者继续运行，程序最终退出成功。
mod support;

use tokio::sync::mpsc;
use vertx_rs::{
    EventBus, ExecutionInfo, IncomingRequest, RequestAddress, Result, Verticle, Vertx, VertxError,
};

const SERVICE: RequestAddress<Command, String> = RequestAddress::new("service");
const FALLBACK: RequestAddress<Command, String> = RequestAddress::new("service.fallback");
type ExceptionReport = (&'static str, &'static str);

#[derive(Clone, Copy)]
enum Command {
    Reject,
    Error,
    Panic,
    Health,
}

fn handle_command(request: IncomingRequest<Command, String>) -> Result<()> {
    let reply = match *request.body() {
        Command::Reject => request.fail(409, "business rejected"),
        Command::Error => return Err(VertxError::Other("message processing error".into())),
        Command::Panic => panic!("expected message processing panic"),
        Command::Health => request.reply("healthy".to_owned()),
    };
    support::ignore_late_reply(reply)
}

struct Service {
    reports: mpsc::UnboundedSender<ExceptionReport>,
}

impl Verticle for Service {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let bus = vertx.event_bus();
        let mut consumer = bus.consumer(&SERVICE)?;
        let reports = self.reports.clone();
        consumer
            .set_exception_handler(move |error| report_exception(&reports, "subscription", error));
        consumer.handler(handle_command)?;
        bus.consumer(&FALLBACK)?.handler(handle_command)?;
        Ok(())
    }
}

fn report_exception(
    reports: &mpsc::UnboundedSender<ExceptionReport>,
    layer: &'static str,
    error: &VertxError,
) {
    assert!(ExecutionInfo::current().is_some());
    let _ = reports.send((layer, error.kind()));
}

async fn check_exception(
    bus: &EventBus,
    address: &RequestAddress<'_, Command, String>,
    command: Command,
    reports: &mut mpsc::UnboundedReceiver<ExceptionReport>,
    expected: ExceptionReport,
) {
    // let request = bus.request(address, command);
    // let response = request.await;
    let response = bus.request(address, command).await;
    assert!(matches!(response, Err(VertxError::ReplyClosed)));

    // let receive_report = reports.recv();
    // let report = receive_report.await;
    // assert_eq!(report, Some(expected));
    assert_eq!(reports.recv().await, Some(expected));
}

async fn run(vertx: &Vertx) -> Result<()> {
    let (events, mut received) = mpsc::unbounded_channel();
    let global = events.clone();
    vertx.set_exception_handler(move |error| report_exception(&global, "global", error))?;
    let reports = events.clone();
    // let startup = vertx.deploy(move || Service { reports });
    // let startup_result = startup.await;
    // let group = startup_result?;
    let group = vertx.deploy(move || Service { reports }).await?;
    let deployment = group.single_member().expect("deploy starts one member");
    deployment
        .set_exception_handler(move |error| report_exception(&events, "deployment", error))?;
    let bus = vertx.event_bus();
    // let request = bus.request(&SERVICE, Command::Reject);
    // let rejection = request.await;
    let rejection = bus.request(&SERVICE, Command::Reject).await;
    assert!(matches!(
        rejection,
        Err(VertxError::RecipientFailure { code: 409, .. })
    ));
    // let request = bus.request(&SERVICE, Command::Health);
    // let health_result = request.await;
    // let healthy = health_result?;
    let healthy = bus.request(&SERVICE, Command::Health).await?;
    assert_eq!(healthy, "healthy");
    assert!(matches!(
        received.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    println!("business rejection: RecipientFailure; no exception hook");

    let expected = ("subscription", "other");
    // let check = check_exception(&bus, &SERVICE, Command::Error, &mut received, expected);
    // check.await;
    check_exception(&bus, &SERVICE, Command::Error, &mut received, expected).await;
    println!("message error reached subscription hook");

    let expected = ("deployment", "other");
    // let check = check_exception(&bus, &FALLBACK, Command::Error, &mut received, expected);
    // check.await;
    check_exception(&bus, &FALLBACK, Command::Error, &mut received, expected).await;
    println!("message error reached deployment hook");
    deployment.clear_exception_handler()?;

    let expected = ("global", "panic");
    // let check = check_exception(&bus, &FALLBACK, Command::Panic, &mut received, expected);
    // check.await;
    check_exception(&bus, &FALLBACK, Command::Panic, &mut received, expected).await;
    println!("message panic reached instance hook");

    // let request = bus.request(&FALLBACK, Command::Health);
    // let health_result = request.await;
    // let healthy = health_result?;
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
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()?;
    // let scenario = run(&vertx);
    // let run_and_close = support::run_and_close(&vertx, scenario);
    // run_and_close.await
    support::run_and_close(&vertx, run(&vertx)).await
}
