# vertx-rs

用 Rust 和 Tokio 实现的单进程 Vert.x 执行核心。适合小范围试用，公共 API 仍会调整。
需要 Rust 1.100.0 或更高版本，使用 Edition 2024。

```text
应用持有 VertxRuntime ──── 创建线程、配置异常回调、排空和关闭
          │ vertx()
          ▼
        &Vertx ── 部署 Verticle ── EventLoop 固定线程，可持有 !Send 状态
          ├────── EventBus ───── 有界消息队列、请求和回复
          └────── Worker ─────── 固定线程池，处理异步任务与同步阻塞操作
```

## 运行示例

在仓库根目录运行。示例自带客户端，无需外部服务。

```sh
cargo run --example ping_pong
cargo run --example counter
cargo run --example supervisor
cargo run --example typed_service
cargo run --example message_traces
cargo run -p vertx-rs-codec --example tcp_framed_request
cargo run --example graceful_shutdown
cargo run -p vertx-rs-axum --example axum_http1
```

## 接入应用

将应用与本仓库放在同一父目录。在应用的 `Cargo.toml` 中添加依赖。

```toml
[dependencies]
vertx-rs = { path = "../vertx-rs" }
tokio = { version = "1.54", features = ["rt", "macros", "time"] }
```

把以下代码保存为 `src/main.rs`，执行 `cargo run`，预期输出 `pong`。

```rust
use vertx_rs::{RequestAddress, Result, Verticle, Vertx, VertxRuntime};

const PING: RequestAddress<(), &'static str> = RequestAddress::new("ping");
struct Pinger;

impl Verticle for Pinger {
    async fn start(&mut self, vx: &Vertx) -> Result<()> {
        vx.event_bus().respond(&PING, |_| async { "pong" })?;
        Ok(())
    }
}

async fn run(vx: &Vertx) -> Result<()> {
    let group = vx.deploy(Pinger).await?;
    let reply = vx.event_bus().request(&PING, ()).await?;
    println!("{reply}");
    group.stop().await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()?;
    let result = run(runtime.vertx()).await;
    let closed = runtime.close().await;
    if let (Err(_), Err(error)) = (&result, &closed) {
        eprintln!("关闭也失败了 {error}");
    }
    result.and(closed)
}
```

## 如何选 API

| 需求 | 写法 |
|---|---|
| 任务、超时、周期工作 | 在 `vx.spawn` 或 EventLoop 上的 `vx.spawn_local` 中使用 `tokio::time`。用 `vx.until_stopping(ticks.tick()).await` 等到下一轮或停止 |
| 已知接收端的直接通信 | Tokio 的 `mpsc`、`oneshot`、`watch` |
| 按地址收消息，单个任务独占状态 | 在 `start` 调用 `bus.subscribe` 或 `bus.serve`，在同一 Context 的任务中循环 `recv` |
| 重复发送到一个地址 | `let sender = bus.sender(&address);`，循环内用 `sender.send(value).await?` |
| 批量导出消息耗时 | 启用 `MessageTracing::Sampled`，在应用自己的 Tokio 任务里读取 [观测批次](docs/diagnostics.md#事件总线观测) |
| 每条消息独立处理 | `bus.consumer(&address)?.handler(...)` 或自动回复的 `bus.respond`。每个订阅默认串行，按需设置并发 |
| 延后回复、返回 headers | `bus.request_consumer(&address)?.handler(...)` 或 `serve`，取出一次性的 `Reply` |
| 字节协议 | 可选的 `vertx-rs-codec` 适配器负责在边界编解码 |

常用的 `EventBus`、`MessageAddress`、`RequestAddress` 从 crate 根导入。配置、接收器、消息和订阅类型在 `vertx_rs::eventbus`。

## 试用时注意

- 应用保留唯一的 `VertxRuntime`。传给业务的是 `&Vertx`，长期任务可以克隆它。业务需要退出时，用应用提供的通道通知外层，任务可用 `vx.stopping().await` 等待所属作用域停止。
- 显式等待 `runtime.close().await`。成功表示线程已回收。丢弃所有者只发起关闭。要让已接收的 TCP 请求先完成，调用 `runtime.close_with_drain(&[server], grace).await`。
- EventLoop 上避免阻塞。用 `execute_blocking` 提交同步工作，已开始的闭包需要自行结束。为外部 I/O 设置期限。
- EventBus 仅限进程内。请求超时后，已入队的消息仍可能被处理。重试写操作前考虑幂等性。
- 可选的 `vertx-rs-axum` 适配器提供 HTTP/1.1 接入。独立应用可参考 [tests/downstream](https://github.com/stream-iori/vertx-rs/tree/main/tests/downstream)。

[学习路径](https://github.com/stream-iori/vertx-rs/blob/main/docs/getting-started.md) · [设计边界](https://github.com/stream-iori/vertx-rs/blob/main/docs/scope.md) · [完整文档](https://github.com/stream-iori/vertx-rs/blob/main/docs/index.md) · [Apache-2.0](https://github.com/stream-iori/vertx-rs/blob/main/LICENSE)
