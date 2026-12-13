# vertx-rs-codec

在协议边界解码请求、调用类型化 EventBus、编码回复。核心库直接传递 Rust 值。分帧由 TCP 连接层负责。

```rust
use vertx_rs::{eventbus::{EventBus, RequestAddress}, Result};
use vertx_rs_codec::ByteRequestAdapter;

const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");
async fn handle_frame(event_bus: &EventBus, bytes: &[u8]) -> Result<Vec<u8>> {
    ByteRequestAdapter::new(event_bus, DOUBLE).request(bytes).await
}
```

默认支持 `Vec<u8>`、UTF-8 `String` 和大端 `u32`。自定义协议实现 `Codec<T>`，通过 `ByteRequestAdapter::with_codecs` 显式传入两端的编解码器。解码失败时不会投递。请求超时覆盖入队和等待回复，不包含同步编解码。

在工作区运行 `cargo run -p vertx-rs-codec --example tcp_framed_request` 验证完整链路。
