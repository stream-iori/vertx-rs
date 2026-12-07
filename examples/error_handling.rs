//! 对照业务拒绝、普通 Err 和 panic，演示订阅、部署与实例的异常回调。
//! cargo run --example error_handling
//! 预期会出现 panic hook 输出和错误日志，但消费者继续运行，程序最终退出成功。
mod support;

use tokio::sync::mpsc;
use vertx_rs::{
    Envelope, EventBus, ExecutionInfo, RequestAddress, Result, Verticle, Vertx, VertxError,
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

fn handle_command(request: Envelope<Command>) -> Result<vertx_rs::ResponseMessage<String>> {
    match *request.body() {
        Command::Reject => Err(VertxError::RecipientFailure {
            code: 409,
            message: "business rejected".into(),
        }),
        Command::Error => Err(VertxError::Other("message processing error".into())),
        Command::Panic => panic!("expected message processing panic"),
        Command::Health => Ok("healthy".to_owned().into()),
    }
}

struct Service {
    reports: mpsc::UnboundedSender<ExceptionReport>,
}

impl Verticle for Service {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let bus = vertx.event_bus();
        let mut consumer = bus.request_consumer(&SERVICE)?;
        let reports = self.reports.clone();
        consumer
            .set_exception_handler(move |error| report_exception(&reports, "subscription", error));
        consumer.handler(handle_command)?;
        bus.request_consumer(&FALLBACK)?.handler(handle_command)?;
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
    let response = bus.request(address, command).await;
    assert!(matches!(response, Err(VertxError::ReplyClosed)));

    assert_eq!(reports.recv().await, Some(expected));
}

async fn run(vertx: &Vertx) -> Result<()> {
    let (events, mut received) = mpsc::unbounded_channel();
    let instance_reports = events.clone();
    vertx.set_exception_handler(move |error| {
        report_exception(&instance_reports, "instance", error)
    })?;
    let group = vertx
        .deploy(Service {
            reports: events.clone(),
        })
        .await?;
    let deployment = group.single_member().expect("deploy starts one member");
    deployment
        .set_exception_handler(move |error| report_exception(&events, "deployment", error))?;
    let bus = vertx.event_bus();
    // 业务拒绝直接回复请求方。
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

    // service 有自己的异常回调。
    check_exception(
        &bus,
        &SERVICE,
        Command::Error,
        &mut received,
        ("subscription", "other"),
    )
    .await;
    println!("message error reached subscription hook");

    // fallback 的异常交给所属部署。
    check_exception(
        &bus,
        &FALLBACK,
        Command::Error,
        &mut received,
        ("deployment", "other"),
    )
    .await;
    println!("message error reached deployment hook");
    deployment.clear_exception_handler()?;

    // 清除部署回调后，fallback 的异常交给 Vertx 实例。
    check_exception(
        &bus,
        &FALLBACK,
        Command::Panic,
        &mut received,
        ("instance", "panic"),
    )
    .await;
    println!("message panic reached instance hook");

    // panic 之后，同一个消费者还能处理下一条请求。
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
    support::run_and_close(&vertx, run(&vertx)).await
}
