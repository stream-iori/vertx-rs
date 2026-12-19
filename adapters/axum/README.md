# vertx-rs-axum

把 Axum Router 接入 vertx-rs 管理的 HTTP/1.1 服务。由 EventLoop 处理连接，应用持有 `Vertx`，负责决定何时排空和关闭。

## 接入

应用和 vertx-rs 仓库放在同一父目录。使用 Rust 1.100.0 或更高版本。

```toml
[dependencies]
vertx-rs = { path = "../vertx-rs" }
vertx-rs-axum = { path = "../vertx-rs/adapters/axum" }
axum = { version = "0.8.9", default-features = false, features = ["http1", "tokio"] }
tokio = { version = "1.54", features = ["rt", "macros"] }
```

```rust
use axum::{Router, routing::get};
use std::time::Duration;
use vertx_rs::{Result, Vertx};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::builder().event_loop_threads(1).worker_threads(2).build()?;
    let router = Router::new().route("/", get(|| async { "hello" }));
    let addr = ([127, 0, 0, 1], 0).into();
    let server = match vertx_rs_axum::serve_axum(&vertx, addr, router).await {
        Ok(server) => server,
        Err(error) => {
            if let Err(cleanup) = vertx.close().await {
                eprintln!("关闭实例失败 {cleanup}");
            }
            return Err(error);
        }
    };
    println!("http://{}/", server.local_addr());
    // 接入长期运行的应用时，在这里等待应用自己的退出信号。
    vertx.close_with_drain(&[server], Duration::from_secs(5)).await
}
```

这段代码验证绑定和关闭。要实际发送请求，在仓库根目录运行以下示例。

```sh
cargo run -p vertx-rs-axum --example axum_http1
cargo run --manifest-path tests/downstream/Cargo.toml
```

- 用 `serve_axum_with_options` 配置连接上限。部署内用 `serve_axum_local` 绑定当前 EventLoop，自定义连接上限用 `serve_axum_local_with_options`。连接错误由服务的 Context 异常回调处理，缺省时用实例的 `VertxBuilder::exception_handler`，都未设置时用 `tracing` 记录。HTTP 响应状态由 Router 处理。
- 用 `server.close(grace).await` 单独停止服务，或把服务交给 `vertx.close_with_drain` 一起排空。排空期间，在途请求仍可使用 EventBus、Worker 和阻塞池。
- [独立应用](https://github.com/stream-iori/vertx-rs/tree/main/tests/downstream) 演示并发 HTTP 请求、消息背压和关闭验证。

采用 Apache-2.0 许可证。
