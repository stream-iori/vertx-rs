//! 一次部署两个 Echo，共用系统分配的随机端口，各接收一条连接。
//! cargo run --example tcp_shared_listener

use std::net::Ipv4Addr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use vertx_rs::net::TcpListener;
use vertx_rs::{EventLoopContext, Result, Verticle, Vertx, VertxError};

async fn run(vertx: &Vertx) -> Result<()> {
    let group = vertx.deployment_builder().deploy_many(2, |_| Echo).await?;
    let addrs = group.tcp_addrs()?;
    let &[addr] = addrs.as_slice() else {
        return Err(VertxError::other("两个 Echo 应共用一个监听地址"));
    };
    println!("共享监听地址 {addr}");

    // 每次新建连接，两个 Echo 各回显一次。
    for byte in [1, 2] {
        let mut client = TcpStream::connect(addr).await?;
        client.write_u8(byte).await?;
        if client.read_u8().await? != byte {
            return Err(VertxError::other("回显内容不一致"));
        }
    }
    Ok(())
}

struct Echo;

impl Verticle for Echo {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        // 同一批的两个实例都传 0，共用系统分配的端口。
        let listener = ctx.listen_tcp((Ipv4Addr::LOCALHOST, 0).into()).await?;

        // 在后台等连接，让 start 先返回，主程序才能继续部署和连接。
        ctx.spawn(async move {
            if let Err(error) = echo_once(listener).await {
                eprintln!("TCP 回显失败：{error}");
            }
        })?;
        Ok(())
    }
}

async fn echo_once(mut listener: TcpListener) -> Result<()> {
    let (mut socket, _) = listener.accept().await?;
    let byte = socket.read_u8().await?;
    socket.write_u8(byte).await?;
    println!("{:?} 已回显 {byte}", std::thread::current().id());
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::builder().event_loop_threads(2).build()?;
    let result = tokio::time::timeout(Duration::from_secs(5), run(&vertx)).await;
    let closed = vertx.close().await;
    result
        .map_err(|_| VertxError::other("共享监听示例超时"))?
        .and(closed)
}
