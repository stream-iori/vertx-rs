#[path = "../examples/support/mod.rs"]
mod support;
use axum::Router;
use axum::extract::{ConnectInfo, State};
use axum::routing::get;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Semaphore, mpsc, oneshot};
use vertx_rs::diagnostics::{CloseStage, ExecutionInfo, ExecutorThread};
use vertx_rs::eventbus::RequestAddress;
use vertx_rs::net::{TcpServer, TcpServerOptions};
use vertx_rs::{EventLoopContext, Result, Verticle, Vertx, VertxError};

const WORK: RequestAddress<(), String> = RequestAddress::new("work");

struct Echo;
impl Verticle for Echo {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        ctx.vertx()
            .event_bus()
            .consumer(&WORK)?
            .register(|request| request.reply("pong".to_owned()))?;
        Ok(())
    }
}

struct RequestState {
    entered: Semaphore,
    finish: Semaphore,
}

struct LocalServer {
    addr: SocketAddr,
    router: Router,
    options: TcpServerOptions,
    ready: Option<oneshot::Sender<(TcpServer, ExecutionInfo)>>,
}

impl Verticle for LocalServer {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let server = vertx_rs_axum::serve_axum_local_with_options(
            ctx,
            self.addr,
            std::mem::take(&mut self.router),
            self.options.clone(),
        )
        .await?;
        let execution = ExecutionInfo::current().unwrap();
        assert!(self.ready.take().unwrap().send((server, execution)).is_ok());
        Ok(())
    }
}

async fn deploy_local(
    vertx: &Vertx,
    addr: SocketAddr,
    router: Router,
    options: TcpServerOptions,
) -> (TcpServer, ExecutionInfo) {
    let (ready, started) = oneshot::channel();
    vertx
        .deploy(LocalServer {
            addr,
            router,
            options,
            ready: Some(ready),
        })
        .await
        .unwrap();
    started.await.unwrap()
}

async fn graceful() {
    let vertx = Vertx::builder()
        .event_loop_threads(2)
        .worker_threads(1)
        .build()
        .unwrap();
    vertx.deploy(Echo).await.unwrap();
    let options =
        TcpServerOptions::default().with_max_connections_per_address(NonZeroUsize::new(8).unwrap());
    let request_state = Arc::new(RequestState {
        entered: Semaphore::new(0),
        finish: Semaphore::new(0),
    });
    let event_bus = vertx.event_bus();
    let router = Router::new()
        .route(
            "/",
            get(
                move |ConnectInfo(peer): ConnectInfo<SocketAddr>,
                      State(state): State<Arc<RequestState>>| {
                    let event_bus = event_bus.clone();
                    async move {
                        let before = ExecutionInfo::current().unwrap();
                        let thread = std::thread::current().id();
                        state.entered.add_permits(1);
                        state.finish.acquire().await.unwrap().forget();
                        let response = event_bus.request(&WORK, ()).await.unwrap();
                        let after = ExecutionInfo::current().unwrap();
                        assert_eq!(before.context_id, after.context_id);
                        assert_eq!(std::thread::current().id(), thread);
                        format!("{response}:{peer}:{:?}", after.event_loop_id.unwrap())
                    }
                },
            ),
        )
        .with_state(request_state.clone());
    let (first, first_execution) =
        deploy_local(&vertx, support::loopback(), router, options.clone()).await;
    let addr = first.local_addr();
    let mut client = TcpStream::connect(addr).await.unwrap();
    let peer = client.local_addr().unwrap();
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    request_state.entered.acquire().await.unwrap().forget();

    let router = Router::new().route(
        "/",
        get(|| async {
            format!(
                "{:?}",
                ExecutionInfo::current().unwrap().event_loop_id.unwrap()
            )
        }),
    );
    let (second, second_execution) = deploy_local(&vertx, addr, router, options).await;
    assert_ne!(
        first_execution.event_loop_id,
        second_execution.event_loop_id
    );
    let grace = Duration::from_secs(2);
    let mut closing = std::pin::pin!(first.close(grace));
    std::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(closing.as_mut(), cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    request_state.finish.add_permits(1);

    let mut response = String::new();
    client.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 200 "));
    let id = first_execution.event_loop_id.unwrap();
    assert!(response.ends_with(&format!("pong:{peer}:{id:?}")));
    closing.await.unwrap();

    let response = support::request(addr).await.unwrap();
    assert_eq!(
        response,
        format!("{:?}", second_execution.event_loop_id.unwrap())
    );
    second.close(grace).await.unwrap();
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn http_drain_keeps_context_and_event_bus_alive() {
    tokio::time::timeout(Duration::from_secs(8), graceful())
        .await
        .unwrap();
}

#[tokio::test]
async fn draining_the_instance_keeps_event_bus_and_blocking_pool_available_for_http() {
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    vertx.deploy(Echo).await.unwrap();
    let state = Arc::new(RequestState {
        entered: Semaphore::new(0),
        finish: Semaphore::new(0),
    });
    let request_state = state.clone();
    let instance = vertx.clone();
    let router = Router::new()
        .route(
            "/",
            get(move |State(state): State<Arc<RequestState>>| {
                let vertx = instance.clone();
                async move {
                    let origin = ExecutionInfo::current().unwrap();
                    assert!(origin.deployment_id.is_none());
                    state.entered.add_permits(1);
                    state.finish.acquire().await.unwrap().forget();
                    let text = vertx.event_bus().request(&WORK, ()).await.unwrap();
                    let work = vertx_rs::EventLoopContext::try_current()
                        .unwrap()
                        .spawn_blocking(move || {
                            let execution = ExecutionInfo::current().unwrap();
                            assert_eq!(execution.context_id, origin.context_id);
                            assert_eq!(execution.executor_thread, ExecutorThread::Blocking);
                            text.to_uppercase()
                        })
                        .unwrap();
                    let response = work.await.unwrap();
                    assert_eq!(ExecutionInfo::current(), Some(origin));
                    response
                }
            }),
        )
        .with_state(request_state);
    let server = vertx_rs_axum::serve_axum(&vertx, support::loopback(), router)
        .await
        .unwrap();
    let addr = server.local_addr();
    let deadline = Duration::from_secs(5);
    let response = tokio::spawn(support::request(addr));
    tokio::time::timeout(deadline, state.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    vertx
        .begin_close_with_drain(std::slice::from_ref(&server), deadline)
        .unwrap();
    let closing = vertx.wait_closed();
    assert_eq!(
        vertx.diagnostics_snapshot().close_stage,
        CloseStage::Draining
    );
    state.finish.add_permits(1);
    assert_eq!(response.await.unwrap().unwrap(), "PONG");
    tokio::time::timeout(deadline, closing)
        .await
        .unwrap()
        .unwrap();
    assert!(
        vertx
            .diagnostics_snapshot()
            .active_thread_operations
            .is_empty()
    );
    drop(std::net::TcpListener::bind(addr).unwrap());
}

#[tokio::test]
async fn application_can_serve_a_router_without_deploying_a_verticle() {
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let router = Router::new().route(
        "/",
        get(|ConnectInfo(peer): ConnectInfo<SocketAddr>| async move {
            let execution = ExecutionInfo::current().unwrap();
            assert_eq!(execution.deployment_id, None);
            peer.to_string()
        }),
    );
    let server = vertx_rs_axum::serve_axum(&vertx, support::loopback(), router)
        .await
        .unwrap();
    let addr = server.local_addr();
    let (first, second) =
        tokio::try_join!(TcpStream::connect(addr), TcpStream::connect(addr)).unwrap();
    let check_peer = async |mut stream: TcpStream| {
        let peer = stream.local_addr().unwrap();
        stream
            .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        assert!(headers.starts_with("HTTP/1.1 200 "));
        assert_eq!(body, peer.to_string());
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(check_peer(first), check_peer(second));
    })
    .await
    .unwrap();
    vertx.close().await.unwrap();
    server.wait_closed().await.unwrap();
    drop(std::net::TcpListener::bind(addr).unwrap());
}

#[tokio::test]
async fn http_connection_panic_emits_a_tcp_error_and_router_keeps_serving() {
    async fn broken() -> &'static str {
        panic!("route failed");
    }

    let (tx, mut errors) = mpsc::unbounded_channel();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .exception_handler(move |event| {
            let error = event.error;
            let _ = tx.send(error.clone());
        })
        .build()
        .unwrap();
    let opts = TcpServerOptions::default();
    let router = Router::new()
        .route("/broken", get(broken))
        .route("/", get(|| async { "healthy" }));
    let server = vertx_rs_axum::serve_axum_with_options(&vertx, support::loopback(), router, opts)
        .await
        .unwrap();
    let addr = server.local_addr();
    let mut client = TcpStream::connect(addr).await.unwrap();
    client
        .write_all(b"GET /broken HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let event = tokio::time::timeout(Duration::from_secs(2), errors.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(event,VertxError::Panic(failure) if failure.message=="route failed"));
    assert_eq!(support::request(addr).await.unwrap(), "healthy");
    server.close(Duration::from_secs(2)).await.unwrap();
    vertx.close().await.unwrap();
    assert!(matches!(
        errors.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    ));
}

#[tokio::test]
async fn local_server_uses_its_deployment_and_releases_the_port_on_stop() {
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let (ready, started) = tokio::sync::oneshot::channel();
    struct LocalRoute(Option<oneshot::Sender<TcpServer>>);

    impl Verticle for LocalRoute {
        async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
            let owner = ctx.id();
            let router = Router::new().route(
                "/",
                get(move || async move {
                    assert_eq!(ExecutionInfo::current().unwrap().context_id, owner);
                    "local"
                }),
            );
            let server = vertx_rs_axum::serve_axum_local(ctx, support::loopback(), router).await?;
            self.0
                .take()
                .unwrap()
                .send(server)
                .map_err(|_| VertxError::ReplyClosed)
        }
    }

    let deployment = vertx.deploy(LocalRoute(Some(ready))).await.unwrap();
    let server = started.await.unwrap();
    let addr = server.local_addr();
    assert_eq!(support::request(addr).await.unwrap(), "local");
    tokio::time::timeout(Duration::from_secs(5), async {
        deployment.stop().await.unwrap();
        server.wait_closed().await.unwrap();
    })
    .await
    .unwrap();
    drop(std::net::TcpListener::bind(addr).unwrap());
    vertx.close().await.unwrap();
}
