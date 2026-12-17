//! 两个部署在各自的 EventLoop 上共用一个 TCP 端口，各接收一条连接。
//! cargo run --example tcp_shared_listener

use std::net::{Ipv4Addr, SocketAddr};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::oneshot,
};
use vertx_rs::{
    Result, Vertx, VertxError,
    diagnostics::{EventLoopId, ExecutionInfo},
    net::TcpListener,
    task::JoinHandle,
};

struct BoundEcho {
    addr: SocketAddr,
    exchange: JoinHandle<Result<EventLoopId>>,
}

async fn echo_once(mut incoming: TcpListener) -> Result<EventLoopId> {
    let (mut socket, _) = incoming.accept().await?;
    let mut byte = [0];
    socket.read_exact(&mut byte).await?;
    socket.write_all(&byte).await?;
    let id = ExecutionInfo::current()
        .and_then(|info| info.event_loop_id)
        .expect("接收任务运行在 EventLoop");
    Ok(id)
}

async fn start_echo(vertx: &Vertx, addr: SocketAddr) -> Result<BoundEcho> {
    let (send, receive) = oneshot::channel();
    vertx
        .deployer()
        .start(async move |ctx| {
            let incoming = ctx.listen_tcp(addr).await?;
            let addr = incoming.local_addr();
            let exchange = ctx.spawn(echo_once(incoming))?;
            send.send(BoundEcho { addr, exchange })
                .map_err(|_| VertxError::Other("应用已退出".into()))
        })
        .await?;
    receive
        .await
        .map_err(|_| VertxError::Other("监听器已退出".into()))
}

async fn check_echo(addr: SocketAddr, byte: u8) -> Result<()> {
    let mut socket = TcpStream::connect(addr).await?;
    socket.write_all(&[byte]).await?;
    let mut echoed = [0];
    socket.read_exact(&mut echoed).await?;
    assert_eq!(echoed, [byte]);
    Ok(())
}

async fn run(vertx: &Vertx) -> Result<()> {
    // 第一个监听器让系统分配端口，第二个使用同一个实际地址。
    let first = start_echo(vertx, (Ipv4Addr::LOCALHOST, 0).into()).await?;
    let second = start_echo(vertx, first.addr).await?;
    assert_eq!(first.addr, second.addr);

    check_echo(first.addr, 41).await?;
    check_echo(first.addr, 42).await?;
    let (a, b) = tokio::try_join!(first.exchange, second.exchange)?;
    let (a, b) = (a?, b?);
    assert_ne!(a, b);
    println!("{} 在 {a:?} 和 {b:?} 上各回显一次", first.addr);
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::builder().event_loop_threads(2).build()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
