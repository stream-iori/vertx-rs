//! 长度前缀 TCP 帧在连接边界编解码，EventBus 传递类型化数据。
//! cargo run -p vertx-rs-codec --example tcp_framed_request

mod support;

use vertx_rs_codec::{ByteRequestAdapter, Codec, U32BeCodec};

use futures::{SinkExt, TryStreamExt};
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_util::codec::{Framed, LengthDelimitedCodec};
use vertx_rs::eventbus::{EventBus, Request, RequestAddress};
use vertx_rs::net::TcpConnection;
use vertx_rs::{EventLoopContext, Result, Verticle, Vertx, VertxError};

const NUMBER_BYTES: usize = size_of::<u32>();
const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");

fn double(request: Request<u32, u32>) -> Result<()> {
    match request.body().checked_mul(2) {
        Some(value) => request.reply(value),
        None => request.fail(400, "number is too large"),
    }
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
    let connection = TcpStream::connect(addr).await?;
    let mut client = framed(connection);
    for value in [21, 7] {
        let bytes = U32BeCodec.encode(value)?;
        client.send(bytes.as_slice()).await?;

        let frame = client
            .try_next()
            .await?
            .ok_or_else(|| VertxError::other("服务器提前关闭了连接"))?;
        let answer = U32BeCodec.decode(&frame)?;
        assert_eq!(answer, value * 2);
        println!("{value} -> {answer}");
    }
    Ok(())
}

struct Double;

impl Verticle for Double {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let event_bus = ctx.vertx().event_bus();
        event_bus.consumer(&DOUBLE)?.register(double)?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    vertx.deploy(Double).await?;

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
    let vertx = Vertx::try_new()?;
    support::run_and_close(&vertx, run).await
}
