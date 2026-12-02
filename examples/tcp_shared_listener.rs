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
        // let listening = vertx.listen_tcp(self.addr);
        // let listen_result = listening.await;
        // let incoming = listen_result?;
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
    // let accepting = incoming.accept();
    // let accept_result = accepting.await;
    // let (mut socket, peer) = accept_result?;
    let (mut socket, peer) = incoming.accept().await?;

    let mut byte = [0];
    // let reading = socket.read_exact(&mut byte);
    // let read_result = reading.await;
    // read_result.map_err(io_error)?;
    socket.read_exact(&mut byte).await.map_err(io_error)?;

    // let writing = socket.write_all(&byte);
    // let write_result = writing.await;
    // write_result.map_err(io_error)?;
    socket.write_all(&byte).await.map_err(io_error)?;
    let event_loop = ExecutionInfo::current()
        .and_then(|execution| execution.event_loop_id)
        .expect("local task runs on an EventLoop");
    println!("{addr} accepted {peer} on {event_loop:?}");
    Ok(event_loop)
}

async fn start_echo(vertx: &Vertx, addr: SocketAddr) -> Result<BoundEcho> {
    let (ready, bound) = oneshot::channel();
    let create_echo = move || Echo {
        addr,
        ready: Some(ready),
    };
    // let deployment = vertx.deploy(create_echo);
    // let deployment_result = deployment.await;
    // deployment_result?;
    vertx.deploy(create_echo).await?;

    // let bound_result = bound.await;
    // bound_result.map_err(|_| support::channel_closed("listener startup"))
    bound
        .await
        .map_err(|_| support::channel_closed("listener startup"))
}

async fn check_echo(addr: SocketAddr, byte: u8) -> Result<()> {
    // let connecting = TcpStream::connect(addr);
    // let connect_result = connecting.await;
    // let mut socket = connect_result.map_err(io_error)?;
    let mut socket = TcpStream::connect(addr).await.map_err(io_error)?;

    let bytes = [byte];
    // let writing = socket.write_all(&bytes);
    // let write_result = writing.await;
    // write_result.map_err(io_error)?;
    socket.write_all(&bytes).await.map_err(io_error)?;

    let mut echoed = [0];
    // let reading = socket.read_exact(&mut echoed);
    // let read_result = reading.await;
    // read_result.map_err(io_error)?;
    socket.read_exact(&mut echoed).await.map_err(io_error)?;
    assert_eq!(echoed, bytes);
    Ok(())
}

fn io_error(error: io::Error) -> VertxError {
    VertxError::Other(format!("TCP echo: {error}"))
}

async fn run(vertx: &Vertx) -> Result<()> {
    // 第一个监听器让系统分配端口，第二个使用同一个实际地址。
    // let first_startup = start_echo(vertx, (Ipv4Addr::LOCALHOST, 0).into());
    // let first_result = first_startup.await;
    // let first = first_result?;
    let first = start_echo(vertx, (Ipv4Addr::LOCALHOST, 0).into()).await?;

    // let second_startup = start_echo(vertx, first.addr);
    // let second_result = second_startup.await;
    // let second = second_result?;
    let second = start_echo(vertx, first.addr).await?;
    assert_eq!(first.addr, second.addr);

    // let first_check = check_echo(first.addr, 41);
    // let first_check_result = first_check.await;
    // first_check_result?;
    check_echo(first.addr, 41).await?;

    // let second_check = check_echo(first.addr, 42);
    // let second_check_result = second_check.await;
    // second_check_result?;
    check_echo(first.addr, 42).await?;

    // let exchange_result = tokio::try_join!(first.exchange, second.exchange);
    // let (first_loop, second_loop) = exchange_result?;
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
    // let scenario = run(&vertx);
    // let run_and_close = support::run_and_close(&vertx, scenario);
    // run_and_close.await
    support::run_and_close(&vertx, run(&vertx)).await
}
