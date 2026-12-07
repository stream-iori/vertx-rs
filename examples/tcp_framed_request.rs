//! 长度前缀 TCP 帧在连接边界编解码，EventBus 传递类型化数据。
//! cargo run --example tcp_framed_request
mod support;

use futures::{SinkExt, TryStreamExt};
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::codec::{Framed, LengthDelimitedCodec};
use vertx_rs::{
    Codec, EventBus, RequestAdapter, RequestAddress, Result, TcpConnection, TcpServerOptions,
    Verticle, Vertx, VertxError,
};

const NUMBER_BYTES: usize = size_of::<u32>();
const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");

struct Doubler;
impl Verticle for Doubler {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        vertx
            .event_bus()
            .request_consumer(&DOUBLE)?
            .handler(|request| {
                request
                    .body()
                    .checked_mul(2)
                    .map(Into::into)
                    .ok_or_else(|| VertxError::RecipientFailure {
                        code: 400,
                        message: "number is too large".into(),
                    })
            })?;
        Ok(())
    }
}

fn framed<T: AsyncRead + AsyncWrite>(io: T) -> Framed<T, LengthDelimitedCodec> {
    LengthDelimitedCodec::builder()
        .max_frame_length(NUMBER_BYTES)
        .new_framed(io)
}

struct U32Codec;

impl Codec<u32> for U32Codec {
    fn encode(&self, value: u32) -> Result<Vec<u8>> {
        Ok(value.to_be_bytes().to_vec())
    }

    fn decode(&self, frame: &[u8]) -> Result<u32> {
        let value = frame
            .try_into()
            .map_err(|_| VertxError::Other("expected four bytes per frame".into()))?;
        Ok(u32::from_be_bytes(value))
    }
}

fn frame_error(error: io::Error) -> VertxError {
    VertxError::Other(format!("TCP frame: {error}"))
}

async fn serve_connection(bus: &EventBus, connection: TcpConnection<'_>) -> Result<()> {
    let mut frames = framed(connection);
    let adapter = RequestAdapter::new(bus, DOUBLE, U32Codec, U32Codec);
    loop {
        // let reading = frames.try_next();
        // let frame_result = reading.await;
        // let Some(frame) = frame_result.map_err(frame_error)? else {
        //     break;
        // };
        let Some(frame) = frames.try_next().await.map_err(frame_error)? else {
            break;
        };
        let bytes = adapter.request(&frame).await?;
        // let sending = frames.send(bytes.as_slice());
        // let send_result = sending.await;
        // send_result.map_err(frame_error)?;
        frames.send(bytes.as_slice()).await.map_err(frame_error)?;
    }
    Ok(())
}

async fn check_client(addr: SocketAddr) -> Result<()> {
    // let connecting = TcpStream::connect(addr);
    // let connect_result = connecting.await;
    // let mut client = connect_result.map_err(frame_error)?;
    let mut client = TcpStream::connect(addr).await.map_err(frame_error)?;
    let length_prefix = (NUMBER_BYTES as u32).to_be_bytes();
    let (first_half, second_half) = length_prefix.split_at(2);
    // 拆开第一帧的长度前缀，把剩余字节和第二帧放在同一次写入里。
    // let writing = client.write_all(first_half);
    // let write_result = writing.await;
    // write_result.map_err(frame_error)?;
    client.write_all(first_half).await.map_err(frame_error)?;
    let remaining = [
        second_half,
        &21_u32.to_be_bytes(),
        &length_prefix,
        &7_u32.to_be_bytes(),
    ]
    .concat();
    // let writing = client.write_all(&remaining);
    // let write_result = writing.await;
    // write_result.map_err(frame_error)?;
    client.write_all(&remaining).await.map_err(frame_error)?;
    let mut replies = framed(client);
    for expected in [42, 14] {
        // let reading = replies.try_next();
        // let frame_result = reading.await;
        // let next_frame = frame_result.map_err(frame_error)?;
        // let frame = next_frame
        //     .ok_or_else(|| VertxError::Other("TCP server closed before replying".into()))?;
        let frame = replies
            .try_next()
            .await
            .map_err(frame_error)?
            .ok_or_else(|| VertxError::Other("TCP server closed before replying".into()))?;
        assert_eq!(U32Codec.decode(&frame)?, expected);
    }
    println!("decoded two TCP responses: 42 and 14");
    Ok(())
}

async fn run(vertx: &Vertx) -> Result<()> {
    // let deployment = vertx.deploy(Doubler);
    // let deployment_result = deployment.await;
    // deployment_result?;
    vertx.deploy(Doubler).await?;

    let bus = vertx.event_bus();
    let addr = (Ipv4Addr::LOCALHOST, 0).into();
    let options = TcpServerOptions::default();
    let handler = async move |connection: TcpConnection<'_>| {
        // let serving = serve_connection(&bus, connection);
        // serving.await
        serve_connection(&bus, connection).await
    };
    // let startup = vertx.serve_tcp(addr, options, handler);
    // let startup_result = startup.await;
    // let server = startup_result?;
    let server = vertx.serve_tcp(addr, options, handler).await?;

    // let check = check_client(server.local_addr());
    // let check_result = check.await;
    // check_result?;
    check_client(server.local_addr()).await?;

    // let shutting_down = server.shutdown(Duration::from_secs(1));
    // shutting_down.await
    server.shutdown(Duration::from_secs(1)).await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    // let scenario = run(&vertx);
    // let run_and_close = support::run_and_close(&vertx, scenario);
    // run_and_close.await
    support::run_and_close(&vertx, run(&vertx)).await
}
