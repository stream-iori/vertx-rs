//! 两个 Verticle 在各自的 EventLoop 上共用一个 TCP 端口，各接收一条连接。
//! cargo run --example tcp_shared_listener
mod support;

use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use vertx_rs::{
    EventLoopId, ExecutionInfo, Result, TaskHandle, TcpIncoming, Verticle, Vertx, VertxError,
};

struct BoundEcho {
    addr: SocketAddr,
    exchange: TaskHandle<EventLoopId>,
}

struct Echo {
    addr: SocketAddr,
    ready: Option<oneshot::Sender<BoundEcho>>,
}

impl Verticle for Echo {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let incoming = vertx.listen_tcp(self.addr).await?;
        let addr = incoming.local_addr();
        let exchange = vertx.spawn_local(echo_once(incoming))?;
        self.ready
            .take()
            .expect("start called once")
            .send(BoundEcho { addr, exchange })
            .map_err(|_| support::channel_closed("listener startup"))
    }
}

async fn echo_once(mut incoming: TcpIncoming) -> Result<EventLoopId> {
    let addr = incoming.local_addr();
    let (mut socket, peer) = incoming.accept().await?;
    let mut byte = [0];
    socket.read_exact(&mut byte).await.map_err(io_error)?;
    socket.write_all(&byte).await.map_err(io_error)?;
    let event_loop = ExecutionInfo::current()
        .and_then(|execution| execution.event_loop_id)
        .expect("local task runs on an EventLoop");
    println!("{addr} accepted {peer} on {event_loop:?}");
    Ok(event_loop)
}

async fn start_echo(vertx: &Vertx, addr: SocketAddr) -> Result<BoundEcho> {
    let (ready, bound) = oneshot::channel();
    vertx
        .deploy(move || Echo {
            addr,
            ready: Some(ready),
        })
        .await?;
    bound
        .await
        .map_err(|_| support::channel_closed("listener startup"))
}

async fn check_echo(addr: SocketAddr, byte: u8) -> Result<()> {
    let mut socket = TcpStream::connect(addr).await.map_err(io_error)?;
    socket.write_all(&[byte]).await.map_err(io_error)?;
    let mut echoed = [0];
    socket.read_exact(&mut echoed).await.map_err(io_error)?;
    assert_eq!(echoed, [byte]);
    Ok(())
}

fn io_error(error: io::Error) -> VertxError {
    VertxError::Other(format!("TCP echo: {error}"))
}

async fn run(vertx: &Vertx) -> Result<()> {
    // 第一个监听器让系统分配端口，第二个使用同一个实际地址。
    let first = start_echo(vertx, (Ipv4Addr::LOCALHOST, 0).into()).await?;
    let second = start_echo(vertx, first.addr).await?;
    assert_eq!(first.addr, second.addr);

    check_echo(first.addr, 41).await?;
    check_echo(first.addr, 42).await?;
    let (first_loop, second_loop) = tokio::try_join!(first.exchange, second.exchange)?;
    assert_ne!(first_loop, second_loop);
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(2)
        .worker_threads(1)
        .build()?;
    support::run_and_close(&vertx, run(&vertx)).await
}
