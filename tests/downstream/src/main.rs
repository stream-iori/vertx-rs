//! External application check. Uses public interfaces and loopback sockets only.
use axum::Router;
use axum::extract::State;
use axum::routing::get;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio::time::timeout;
use vertx_rs::diagnostics::CloseStage;
use vertx_rs::eventbus::{ConsumerOptions, RequestAddress, RequestOptions, Requester};
use vertx_rs::runtime::BlockingPoolOptions;
use vertx_rs::{Result, Verticle, Vertx, VertxError};

const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");
const HEALTH: RequestAddress<(), bool> = RequestAddress::new("health");
const LIMIT: Duration = Duration::from_secs(5);

struct Calculator {
    gate: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
}

impl Verticle for Calculator {
    async fn start(&mut self, ctx: &vertx_rs::EventLoopContext) -> Result<()> {
        ctx.vertx()
            .event_bus()
            .consumer(&HEALTH)?
            .register(|request| request.reply(true))?;
        let mut gate = self.gate.take();
        let calculator = ctx.blocking_executor("calculator")?;
        let options = ConsumerOptions::new()
            .with_queue_capacity(1)
            .with_max_concurrency(1);
        ctx.vertx()
            .event_bus()
            .consumer(&DOUBLE)?
            .options(options)
            .register(move |request| {
                let n = *request.body();
                let calculator = calculator.clone();
                let pause = if n == 21 { gate.take() } else { None };
                async move {
                    if let Some((started, resume)) = pause {
                        started.send(()).unwrap();
                        resume.await.unwrap();
                    }
                    match calculator.spawn(move || n.checked_mul(2))?.await? {
                        Some(value) => request.reply(value),
                        None => request.fail(422, "overflow"),
                    }
                }
            })?;
        Ok(())
    }
}

async fn answer(State(double): State<Requester<u32, u32>>) -> String {
    double.request(21).await.unwrap().to_string()
}

async fn http(addr: SocketAddr) {
    let mut socket = TcpStream::connect(addr).await.unwrap();
    socket
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 200 "));
    assert!(response.ends_with("\r\n\r\n42"), "{response}");
}

async fn cycle(vertx: &Vertx) -> Result<()> {
    let (started, ready) = oneshot::channel();
    let (resume, gate) = oneshot::channel();
    let calculator = vertx
        .deploy(Calculator {
            gate: Some((started, gate)),
        })
        .await?;
    assert_eq!(
        vertx.deployment(calculator.id()).unwrap().name(),
        std::any::type_name::<Calculator>()
    );
    let event_bus = vertx.event_bus();
    assert!(event_bus.request(&HEALTH, ()).await?);
    assert!(matches!(
        event_bus.request(&DOUBLE, u32::MAX).await,
        Err(VertxError::RequestRejected { code: 422, .. })
    ));
    let router = Router::new()
        .route("/", get(answer))
        .with_state(event_bus.requester(&DOUBLE));
    let server = vertx_rs_axum::serve_axum(vertx, "127.0.0.1:0".parse().unwrap(), router).await?;
    let addr = server.local_addr();
    let first = tokio::spawn(http(addr));

    // Hold the first handler, fill its one-slot mailbox, then time out at admission.
    ready.await.unwrap();
    let queued = tokio::spawn(http(addr));
    while vertx.diagnostics_snapshot().queued_messages != 1 {
        tokio::task::yield_now().await;
    }
    let options = RequestOptions::new().with_timeout(Duration::from_millis(25));
    assert!(matches!(
        event_bus.request_with_options(&DOUBLE, 9, options).await,
        Err(VertxError::RequestTimeout(_))
    ));
    assert_eq!(vertx.diagnostics_snapshot().waiting_senders, 0);
    let (notify, begin_close) = oneshot::channel();
    vertx.spawn(async move {
        notify.send(()).unwrap();
    })?;
    begin_close.await.unwrap();
    vertx.begin_close_with_drain(&[server], LIMIT)?;
    let closing = vertx.wait_closed();
    // Both HTTP requests were accepted before drain and still need the named calculator pool.
    resume.send(()).unwrap();
    closing.await?;
    first.await.unwrap();
    queued.await.unwrap();
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!(snapshot.close_stage, CloseStage::Closed);
    assert_eq!(
        snapshot.active_deployments + snapshot.active_tasks + snapshot.active_consumers,
        0
    );
    assert_eq!(
        snapshot.queued_messages + snapshot.waiting_senders + snapshot.reserved_slots,
        0
    );
    assert!(snapshot.active_thread_operations.is_empty());
    std::net::TcpListener::bind(addr).unwrap();
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    for _ in 0..10 {
        let vertx = Vertx::builder()
            .event_loop_threads(2)
            .worker_threads(2)
            .default_blocking_pool(BlockingPoolOptions::new(1, 8))
            .blocking_pool("calculator", BlockingPoolOptions::new(2, 8))
            .build()?;
        let result = timeout(Duration::from_secs(15), cycle(&vertx)).await;
        // An early error or timeout can skip the drain. Otherwise close observes its result.
        let closed = timeout(LIMIT, vertx.close()).await;
        result.expect("application stalled")?;
        closed.expect("shutdown stalled")?;
    }
    println!("10 HTTP / EventBus / Blocking cycles completed");
    Ok(())
}
