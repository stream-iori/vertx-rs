//! 两个 Verticle 在各自的 EventLoop 上共用一个 TCP 端口，各接收一条连接。
//! cargo run --example tcp_shared_listener
mod support;

use std::net::{Ipv4Addr, SocketAddr};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use vertx_rs::{
    Result, Verticle, Vertx, VertxRuntime, diagnostics::EventLoopId, diagnostics::ExecutionInfo,
    eventbus::RequestAddress, net::TcpIncoming, task::JoinHandle,
};

struct BoundEcho {
    addr: SocketAddr,
    exchange: JoinHandle<Result<EventLoopId>>,
}

struct Echo {
    addr: SocketAddr,
    bound_at: &'static str,
}

impl Verticle for Echo {
    async fn start(&mut self, vertx: &vertx_rs::LocalContext) -> Result<()> {
        let incoming = vertx.listen_tcp(self.addr).await?;
        let addr = incoming.local_addr();
        let exchange = vertx.spawn(echo_once(incoming))?;
        let mut bound = Some(BoundEcho { addr, exchange });
        vertx
            .request_consumer(&RequestAddress::<(), BoundEcho>::new(self.bound_at))?
            .handler(move |request| match bound.take() {
                Some(bound) => support::ignore_late_reply(request.reply(bound)),
                None => support::ignore_late_reply(request.fail(409, "listener already claimed")),
            })?;
        Ok(())
    }
}

async fn echo_once(mut incoming: TcpIncoming) -> Result<EventLoopId> {
    let addr = incoming.local_addr();

    let (mut socket, peer) = incoming.accept().await?;

    let mut byte = [0];

    socket.read_exact(&mut byte).await?;

    socket.write_all(&byte).await?;
    let event_loop = ExecutionInfo::current()
        .and_then(|execution| execution.event_loop_id)
        .expect("local task runs on an EventLoop");
    println!("{addr} accepted {peer} on {event_loop:?}");
    Ok(event_loop)
}

async fn start_echo(vertx: &Vertx, addr: SocketAddr, bound_at: &'static str) -> Result<BoundEcho> {
    vertx.deploy(Echo { addr, bound_at }).await?;
    vertx
        .event_bus()
        .request(&RequestAddress::new(bound_at), ())
        .await
}

async fn check_echo(addr: SocketAddr, byte: u8) -> Result<()> {
    let mut socket = TcpStream::connect(addr).await?;

    let bytes = [byte];

    socket.write_all(&bytes).await?;

    let mut echoed = [0];

    socket.read_exact(&mut echoed).await?;
    assert_eq!(echoed, bytes);
    Ok(())
}

async fn run(vertx: &Vertx) -> Result<()> {
    // 第一个监听器让系统分配端口，第二个使用同一个实际地址。
    let first = start_echo(vertx, (Ipv4Addr::LOCALHOST, 0).into(), "echo.first.bound").await?;
    let second = start_echo(vertx, first.addr, "echo.second.bound").await?;
    assert_eq!(first.addr, second.addr);

    check_echo(first.addr, 41).await?;

    check_echo(first.addr, 42).await?;

    let (first_loop, second_loop) = tokio::try_join!(first.exchange, second.exchange)?;
    assert_ne!(first_loop?, second_loop?);
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let mut runtime = VertxRuntime::builder()
        .event_loop_threads(2)
        .worker_threads(1)
        .build()?;
    support::run_and_close(&mut runtime, run).await
}
