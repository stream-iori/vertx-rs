//! 长度前缀 TCP 帧在连接边界编解码，EventBus 传递类型化数据。
//! cargo run -p vertx-rs-codec --example tcp_framed_request

mod support;

use vertx_rs_codec::{ByteRequestAdapter, Codec, U32BeCodec};

use futures::{SinkExt, TryStreamExt};
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::codec::{Framed, LengthDelimitedCodec};
use vertx_rs::{
    Result, Vertx, VertxError,
    eventbus::{EventBus, Request, RequestAddress},
    net::TcpConnection,
};

const NUMBER_BYTES: usize = size_of::<u32>();
const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");

fn double(request: Request<u32, u32>) -> Result<()> {
    let reply = match request.body().checked_mul(2) {
        Some(value) => request.reply(value),
        None => request.fail(400, "number is too large"),
    };
    support::ignore_late_reply(reply)
}

fn framed<T: AsyncRead + AsyncWrite>(io: T) -> Framed<T, LengthDelimitedCodec> {
    LengthDelimitedCodec::builder()
        .max_frame_length(NUMBER_BYTES)
        .new_framed(io)
}

async fn serve_connection(event_bus: &EventBus, connection: TcpConnection<'_>) -> Result<()> {
    let mut frames = framed(connection);
    let adapter = ByteRequestAdapter::new(event_bus, DOUBLE);
    while let Some(frame) = frames.try_next().await? {
        let bytes = adapter.request(&frame).await?;
        frames.send(bytes.as_slice()).await?;
    }
    Ok(())
}

async fn check_client(addr: SocketAddr) -> Result<()> {
    let mut client = TcpStream::connect(addr).await?;
    let length_prefix = (NUMBER_BYTES as u32).to_be_bytes();
    let (first_half, second_half) = length_prefix.split_at(2);
    // 拆开第一帧的长度前缀，把剩余字节和第二帧放在同一次写入里。
    client.write_all(first_half).await?;
    let remaining = [
        second_half,
        &21_u32.to_be_bytes(),
        &length_prefix,
        &7_u32.to_be_bytes(),
    ]
    .concat();

    client.write_all(&remaining).await?;
    let mut replies = framed(client);
    for expected in [42, 14] {
        let frame = replies
            .try_next()
            .await?
            .ok_or_else(|| VertxError::Other("TCP server closed before replying".into()))?;
        assert_eq!(U32BeCodec.decode(&frame)?, expected);
    }
    println!("decoded two TCP responses: 42 and 14");
    Ok(())
}

async fn run(vertx: &Vertx) -> Result<()> {
    vertx
        .deployer()
        .start(async |ctx| {
            ctx.vertx().event_bus().on_request(&DOUBLE, double)?;
            Ok(())
        })
        .await?;

    let event_bus = vertx.event_bus();
    let addr = (Ipv4Addr::LOCALHOST, 0).into();
    let handler =
        async move |connection: TcpConnection<'_>| serve_connection(&event_bus, connection).await;

    let server = vertx.serve_tcp(addr, handler).await?;

    check_client(server.local_addr()).await?;

    server.close(Duration::from_secs(1)).await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    support::run_and_close(&vertx, run).await
}
