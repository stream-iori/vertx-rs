//! 对照业务拒绝、普通 Err 和 panic，演示订阅、部署与实例的异常回调。
//! cargo run --example error_handling
//! 预期会出现 panic hook 输出和错误日志，但消费者继续运行，程序最终退出成功。
mod support;

use std::sync::{Arc, Mutex};
use vertx_rs::{
    ConsumerOptions, EventBus, ExecutionInfo, RequestAddress, RequestMessage, Result, Verticle,
    Vertx, VertxError, VertxRuntime,
};

const SERVICE: RequestAddress<Command, String> = RequestAddress::new("service");
const FALLBACK: RequestAddress<Command, String> = RequestAddress::new("service.fallback");
type ExceptionReport = (&'static str, &'static str);
type ExceptionReports = Arc<Mutex<Vec<ExceptionReport>>>;

#[derive(Clone, Copy)]
enum Command {
    Reject,
    Error,
    Panic,
    Health,
}

fn handle_command(request: RequestMessage<Command, String>) -> Result<()> {
    match *request.body() {
        Command::Reject => support::ignore_late_reply(request.fail(409, "business rejected")),
        Command::Error => Err(VertxError::Other("message processing error".into())),
        Command::Panic => panic!("expected message processing panic"),
        Command::Health => support::ignore_late_reply(request.reply("healthy".to_owned())),
    }
}

struct Service {
    reports: ExceptionReports,
}

impl Verticle for Service {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let bus = vertx.event_bus();
        let serial = ConsumerOptions::new().with_max_in_flight(1);
        let mut consumer = bus.request_consumer_with(&SERVICE, serial.clone())?;
        let reports = self.reports.clone();
        consumer
            .set_exception_handler(move |error| report_exception(&reports, "subscription", error));
        consumer.handler(handle_command)?;
        bus.request_consumer_with(&FALLBACK, serial)?
            .handler(handle_command)?;
        Ok(())
    }
}

fn report_exception(reports: &ExceptionReports, layer: &'static str, error: &VertxError) {
    assert!(ExecutionInfo::current().is_some());
    reports.lock().unwrap().push((layer, error.kind()));
}

async fn check_exception(
    bus: &EventBus,
    address: &RequestAddress<'_, Command, String>,
    command: Command,
    reports: &ExceptionReports,
    expected: ExceptionReport,
) -> Result<()> {
    let response = bus.request(address, command).await;
    assert!(matches!(response, Err(VertxError::ReplyClosed)));

    // 同一个消费者串行处理，健康请求回包时前一条消息的异常回调已完成。
    assert_eq!(bus.request(address, Command::Health).await?, "healthy");
    assert_eq!(std::mem::take(&mut *reports.lock().unwrap()), [expected]);
    Ok(())
}

async fn run(runtime: &VertxRuntime) -> Result<()> {
    let vertx = runtime.vertx();
    let events = ExceptionReports::default();
    let instance_reports = events.clone();
    runtime.set_exception_handler(move |error| {
        report_exception(&instance_reports, "instance", error)
    })?;
    let group = vertx
        .deploy(Service {
            reports: events.clone(),
        })
        .await?;
    let deployment = group.single_member().expect("deploy starts one member");
    let deployment_reports = events.clone();
    deployment.set_exception_handler(move |error| {
        report_exception(&deployment_reports, "deployment", error)
    })?;
    let bus = vertx.event_bus();
    // 业务拒绝直接回复请求方。
    let rejection = bus.request(&SERVICE, Command::Reject).await;
    assert!(matches!(
        rejection,
        Err(VertxError::RecipientFailure { code: 409, .. })
    ));
    let healthy = bus.request(&SERVICE, Command::Health).await?;
    assert_eq!(healthy, "healthy");
    assert!(events.lock().unwrap().is_empty());
    println!("business rejection: RecipientFailure; no exception hook");

    // service 有自己的异常回调。
    check_exception(
        &bus,
        &SERVICE,
        Command::Error,
        &events,
        ("subscription", "other"),
    )
    .await?;
    println!("message error reached subscription hook");

    // fallback 的异常交给所属部署。
    check_exception(
        &bus,
        &FALLBACK,
        Command::Error,
        &events,
        ("deployment", "other"),
    )
    .await?;
    println!("message error reached deployment hook");
    deployment.clear_exception_handler()?;

    // 清除部署回调后，fallback 的异常交给 Vertx 实例。
    check_exception(
        &bus,
        &FALLBACK,
        Command::Panic,
        &events,
        ("instance", "panic"),
    )
    .await?;
    println!("message panic reached instance hook");

    println!("consumer recovered; each exception reported once");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()?;
    support::run_and_close(&runtime, run(&runtime)).await
}
