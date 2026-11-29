//! 长度前缀 TCP 帧在连接边界编解码，EventBus 传递类型化数据。
//! cargo run --example tcp_framed_request
mod support;

use futures::{SinkExt, TryStreamExt};
use std::io;
use std::net::Ipv4Addr;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::codec::{Framed, LengthDelimitedCodec};
use vertx_rs::{
    RequestAddress, Result, TcpConnection, TcpServerOptions, Verticle, Vertx, VertxError,
};

const NUMBER_BYTES: usize = size_of::<u32>();
const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");

struct Doubler;
impl Verticle for Doubler {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let mut requests = vertx.event_bus().request_consumer(&DOUBLE)?;
        vertx.spawn_local(async move {
            while let Some(request) = requests.recv().await? {
                match request.body().checked_mul(2) {
                    Some(value) => support::ignore_late_reply(request.reply(value))?,
                    None => support::ignore_late_reply(request.fail(400, "number is too large"))?,
                }
            }
            Ok(())
        })?;
        Ok(())
    }
}

fn framed<T: AsyncRead + AsyncWrite>(io: T) -> Framed<T, LengthDelimitedCodec> {
    LengthDelimitedCodec::builder()
        .max_frame_length(NUMBER_BYTES)
        .new_framed(io)
}

fn decode(frame: &[u8]) -> Result<u32> {
    let value = frame
        .try_into()
        .map_err(|_| VertxError::Other("expected four bytes per frame".into()))?;
    Ok(u32::from_be_bytes(value))
}

fn frame_error(error: io::Error) -> VertxError {
    VertxError::Other(format!("TCP frame: {error}"))
}

async fn run(vx: &Vertx) -> Result<()> {
    vx.deploy(|| Doubler).await?;
    let bus = vx.event_bus();
    let server = vx
        .serve_tcp(
            (Ipv4Addr::LOCALHOST, 0).into(),
            TcpServerOptions::default(),
            async move |connection: TcpConnection<'_>| {
                let mut frames = framed(connection);
                while let Some(frame) = frames.try_next().await.map_err(frame_error)? {
                    let value = bus.request(&DOUBLE, decode(&frame)?).await?;
                    let response = value.to_be_bytes();
                    frames
                        .send(response.as_slice())
                        .await
                        .map_err(frame_error)?;
                }
                Ok(())
            },
        )
        .await?;

    let mut client = TcpStream::connect(server.local_addr())
        .await
        .map_err(frame_error)?;
    // Split the first length prefix, then send its remainder and the next frame together.
    client.write_all(&[0, 0]).await.map_err(frame_error)?;
    client
        .write_all(&[0, 4, 0, 0, 0, 21, 0, 0, 0, 4, 0, 0, 0, 7])
        .await
        .map_err(frame_error)?;
    let mut replies = framed(client);
    for expected in [42, 14] {
        let frame = replies
            .try_next()
            .await
            .map_err(frame_error)?
            .ok_or(VertxError::ReplyClosed)?;
        assert_eq!(decode(&frame)?, expected);
    }
    println!("decoded two TCP responses: 42 and 14");
    drop(replies);
    server.shutdown(Duration::from_secs(1)).await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    let outcome = support::bounded(run(&vx)).await;
    support::finish(&vx, outcome).await
}

#[cfg(test)]
mod tests {
    use super::{decode, framed};
    use futures::TryStreamExt;
    use tokio::io::{AsyncWriteExt, duplex};

    #[tokio::test]
    async fn retains_partial_frames_and_yields_each_complete_record() {
        let (mut writer, reader) = duplex(32);
        let mut reader = framed(reader);
        writer.write_all(&[0, 0, 0, 4, 0, 0]).await.unwrap();
        assert!(futures::poll!(reader.try_next()).is_pending());
        writer
            .write_all(&[0, 21, 0, 0, 0, 4, 0, 0, 0, 7])
            .await
            .unwrap();
        for expected in [21, 7] {
            let frame = reader.try_next().await.unwrap().unwrap();
            assert_eq!(decode(&frame).unwrap(), expected);
        }
    }

    #[tokio::test]
    async fn rejects_an_oversized_frame_before_reading_its_body() {
        let (mut writer, reader) = duplex(32);
        let mut reader = framed(reader);
        writer.write_all(&5u32.to_be_bytes()).await.unwrap();
        let error = reader.try_next().await.unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    }
}
