//! 启动一个本机 TCP 服务，内置客户端发送四个字节并检查回显。
//! cargo run --example tcp_server

use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use vertx_rs::net::TcpConnection;
use vertx_rs::{Result, Vertx};

async fn echo(mut connection: TcpConnection<'_>) -> Result<()> {
    let mut bytes = [0; 4];
    connection.read_exact(&mut bytes).await?;
    connection.write_all(&bytes).await?;
    Ok(())
}

async fn run(vertx: &Vertx) -> Result<()> {
    // 端口 0 让系统选择可用端口。serve_tcp 返回时已经可以连接。
    let server = vertx.serve_tcp(([127, 0, 0, 1], 0).into(), echo).await?;
    let mut client = TcpStream::connect(server.local_addr()).await?;
    client.write_all(b"ping").await?;
    let mut reply = [0; 4];
    client.read_exact(&mut reply).await?;
    assert_eq!(&reply, b"ping");
    println!(
        "{} 回显 {}",
        server.local_addr(),
        String::from_utf8_lossy(&reply)
    );
    server.close(Duration::from_secs(1)).await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
