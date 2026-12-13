use vertx_rs::{
    Result, VertxError, VertxRuntime, eventbus::RequestAddress, eventbus::RequestOptions,
};
use vertx_rs_codec::{ByteRequestAdapter, Codec, Utf8Codec};
#[tokio::test]
async fn default_codecs_validate_input_and_return_encoded_reply() {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vertx = runtime.vertx();

    const ADDRESS: RequestAddress<String, Vec<u8>> = RequestAddress::new("utf8-to-bytes");
    vertx
        .deployer()
        .start(async |ctx| {
            ctx.vertx().event_bus().on_request(&ADDRESS, |message| {
                assert_eq!(message.headers().get("source"), Some("adapter"));
                let reply = message.body().to_uppercase().into_bytes();
                message.reply(reply)
            })?;
            Ok(())
        })
        .await
        .unwrap();

    let adapter = ByteRequestAdapter::new(&vertx.event_bus(), ADDRESS);
    assert!(matches!(
        adapter.request(&[0xff]).await,
        Err(VertxError::Other(message)) if message.starts_with("invalid UTF-8")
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
        Err(VertxError::Other(message)) if message.starts_with("invalid UTF-8")
    ));
    let reply = adapter
        .request_with_options(
            b"hello",
            RequestOptions::new().with_header("source", "adapter"),
        )
        .await
        .unwrap();
    assert_eq!(reply, b"OLLEH");
    runtime.close().await.unwrap();
}
