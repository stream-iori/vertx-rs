use vertx_rs::{RequestAddress, Result, VertxError, VertxRuntime, eventbus::RequestOptions};
use vertx_rs_codec::{Codec, RequestAdapter, Utf8Codec};
#[tokio::test]
async fn default_codecs_validate_input_and_return_encoded_reply() {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vx = runtime.vertx();

    const ADDRESS: RequestAddress<String, Vec<u8>> = RequestAddress::new("utf8-to-bytes");
    let vertx = vx.clone();
    vx.spawn(async move {
        vertx
            .event_bus()
            .request_consumer(&ADDRESS)?
            .handler(|message| {
                assert_eq!(message.headers().get("source"), Some("adapter"));
                let reply = message.body().to_uppercase().into_bytes();
                message.reply(reply)
            })?;
        Ok(())
    })
    .unwrap()
    .await
    .unwrap();

    let adapter = RequestAdapter::new(&vx.event_bus(), ADDRESS);
    assert!(matches!(
        adapter.request(&[0xff]).await,
        Err(VertxError::Other(message)) if message.starts_with("invalid UTF-8")
    ));
    let reply = adapter
        .request_with(
            "hé".as_bytes(),
            RequestOptions::new().header("source", "adapter"),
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

    let adapter = RequestAdapter::with_codecs(&vx.event_bus(), ADDRESS, Utf8Codec, ReverseBytes);
    assert!(matches!(
        adapter.request(&[0xff]).await,
        Err(VertxError::Other(message)) if message.starts_with("invalid UTF-8")
    ));
    let reply = adapter
        .request_with(b"hello", RequestOptions::new().header("source", "adapter"))
        .await
        .unwrap();
    assert_eq!(reply, b"OLLEH");
    runtime.close().await.unwrap();
}
