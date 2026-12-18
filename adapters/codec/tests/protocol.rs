use vertx_rs::{
    EventLoopContext, Result, Verticle, Vertx, VertxError, eventbus::RequestAddress,
    eventbus::RequestOptions,
};
use vertx_rs_codec::{ByteRequestAdapter, Codec, Utf8Codec};

#[tokio::test]
async fn default_codecs_validate_input_and_return_encoded_reply() {
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();

    const ADDRESS: RequestAddress<String, Vec<u8>> = RequestAddress::new("utf8-to-bytes");
    struct Uppercase;
    impl Verticle for Uppercase {
        async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
            let event_bus = ctx.vertx().event_bus();
            event_bus.consumer(&ADDRESS)?.register(|request| {
                assert_eq!(request.headers().get("source"), Some("adapter"));
                let reply = request.body().to_uppercase().into_bytes();
                request.reply(reply)
            })?;
            Ok(())
        }
    }
    vertx.deploy(Uppercase).await.unwrap();

    let adapter = ByteRequestAdapter::new(&vertx.event_bus(), ADDRESS);
    assert!(matches!(
        adapter.request(&[0xff]).await,
        Err(VertxError::Other(failure)) if failure.message.starts_with("invalid UTF-8")
    ));
    let reply = adapter
        .request_with_options(
            "hé".as_bytes(),
            RequestOptions::new().with_header("source", "adapter"),
        )
        .await
        .unwrap();
    assert_eq!(reply, "HÉ".as_bytes());

    struct ReverseBytes;
    impl Codec<Vec<u8>> for ReverseBytes {
        fn encode(&self, mut value: Vec<u8>) -> Result<Vec<u8>> {
            value.reverse();
            Ok(value)
        }

        fn decode(&self, bytes: &[u8]) -> Result<Vec<u8>> {
            Ok(bytes.iter().rev().copied().collect())
        }
    }

    let adapter =
        ByteRequestAdapter::with_codecs(&vertx.event_bus(), ADDRESS, Utf8Codec, ReverseBytes);
    assert!(matches!(
        adapter.request(&[0xff]).await,
        Err(VertxError::Other(failure)) if failure.message.starts_with("invalid UTF-8")
    ));
    let reply = adapter
        .request_with_options(
            b"hello",
            RequestOptions::new().with_header("source", "adapter"),
        )
        .await
        .unwrap();
    assert_eq!(reply, b"OLLEH");
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn byte_adapter_preserves_raw_payloads_and_service_rejections() {
    const RAW: RequestAddress<Vec<u8>, Vec<u8>> = RequestAddress::new("raw");
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    struct RawEcho;
    impl Verticle for RawEcho {
        async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
            let event_bus = ctx.vertx().event_bus();
            event_bus.consumer(&RAW)?.register(|request| {
                let (bytes, reply) = request.into_body_and_reply();
                if bytes.len() != 4 {
                    return reply.fail(400, "expected four bytes");
                }
                reply.send(bytes)
            })?;
            Ok(())
        }
    }
    vertx.deploy(RawEcho).await.unwrap();

    let adapter = ByteRequestAdapter::new(&vertx.event_bus(), RAW);
    let payload = [0xff, 0, 0x80, 42];
    assert_eq!(adapter.request(&payload).await.unwrap(), payload);
    assert!(matches!(
        adapter.request(&payload[..3]).await,
        Err(VertxError::RequestRejected { code: 400, message }) if message == "expected four bytes"
    ));
    vertx.close().await.unwrap();
}
