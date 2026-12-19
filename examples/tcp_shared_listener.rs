//! 两个部署在各自的 EventLoop 上共用一个 TCP 端口，各接收一条连接。
//! cargo run --example tcp_shared_listener

use std::net::{Ipv4Addr, SocketAddr};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use vertx_rs::diagnostics::{EventLoopId, ExecutionInfo};
use vertx_rs::net::TcpListener;
use vertx_rs::task::TaskHandle;
use vertx_rs::{EventLoopContext, Result, Verticle, Vertx, VertxError};

struct BoundEcho {
    addr: SocketAddr,
    exchange: TaskHandle<Result<EventLoopId>>,
}

async fn echo_once(mut incoming: TcpListener) -> Result<EventLoopId> {
    // 这个任务只接收一次连接，读一个字节并原样写回。
    let (mut socket, _) = incoming.accept().await?;
    let mut byte = [0];
    socket.read_exact(&mut byte).await?;
    socket.write_all(&byte).await?;
    let id = ExecutionInfo::current()
        .and_then(|info| info.event_loop_id)
        .expect("接收任务运行在 EventLoop");
    Ok(id)
}

struct Echo {
    addr: SocketAddr,
    ready: mpsc::Sender<BoundEcho>,
}

impl Verticle for Echo {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let incoming = ctx.listen_tcp(self.addr).await?;
        let addr = incoming.local_addr();
        let exchange = ctx.spawn(echo_once(incoming))?;
        self.ready
            .try_send(BoundEcho { addr, exchange })
            .map_err(|_| VertxError::other("应用已退出"))
    }
}

async fn start_echo(vertx: &Vertx, addr: SocketAddr) -> Result<BoundEcho> {
    let (send, mut receive) = mpsc::channel(1);
    vertx.deploy(Echo { addr, ready: send }).await?;
    receive
        .recv()
        .await
        .ok_or_else(|| VertxError::other("监听器已退出"))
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
    // 两个接收任务早已启动，分别取回它们所在的 EventLoop。
    let first_loop = first.exchange.await??;
    let second_loop = second.exchange.await??;
    assert_ne!(first_loop, second_loop);
    println!(
        "{} 在 {first_loop:?} 和 {second_loop:?} 上各回显一次",
        first.addr
    );
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::builder().event_loop_threads(2).build()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
