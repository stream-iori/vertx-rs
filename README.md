# vertx-rs

用 Rust 和 Tokio 实现的单进程 Vert.x 执行核心。适合小范围试用，公共 API 仍会调整。
需要 Rust 1.100.0 或更高版本，使用 Edition 2024。

```text
VertxRuntime  应用持有，负责创建、排空与关闭
└─ Vertx      实例级任务、根部署、发送消息
   ├─ LocalContext   固定 EventLoop 线程，可跨 await 持有 Rc
   ├─ WorkerContext  共享 Worker 池，同一 Context 的 poll 和析构互斥
   └─ TaskScope      从其他线程把任务发回选定的 Context
```

## 运行示例

在仓库根目录运行。示例自带客户端，无需外部服务。

```sh
cargo run --example ping_pong
cargo run --example counter
cargo run --example supervisor
cargo run --example typed_service
cargo run --example message_traces
cargo run --example error_handling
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
use vertx_rs::{eventbus::RequestAddress, Result, VertxRuntime};

const PING: RequestAddress<(), &'static str> = RequestAddress::new("ping");

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()?;

    runtime.run(async |vx| {
        let service = vx.deploy_fn(async |ctx| {
            ctx.respond(&PING, |_| async { "pong" })?;
            Ok(())
        }).await?;

        let reply = vx.event_bus().request(&PING, ()).await?;
        println!("{reply}");
        service.stop().await
    }).await
}
```

部署返回时服务已就绪。需要自己保存状态或做退出清理时，实现 `Verticle` 的 `start(&LocalContext)` 和 `stop(&StopContext)`。后台任务由创建它的实例或部署管理。

## 如何选 API

| 需求 | 写法 |
|---|---|
| 受管异步任务 | `let job = ctx.spawn(async { 42 })?;` 提交任务，`job.await?` 得到 42。任务返回业务 Result 时再处理内层错误 |
| 周期工作、超时 | 在受管任务里使用 `tokio::time`，用 `ctx.scope()` 捕获所属部署的停止信号 |
| 从外部线程回派 | 复用 `ctx.scope()` 或 `vx.task_scope()?`，调用 `scope.spawn(...)` |
| 同步阻塞或长计算 | `ctx.spawn_blocking(f)?` 立即提交，按同一 Context 的提交顺序执行时选 `ctx.spawn_blocking_ordered(f)?` |
| 已知接收端的直接通信 | Tokio 的 `mpsc`、`oneshot`、`watch` |
| 按地址收消息，单个任务独占状态 | 在 `start` 调用 `ctx.subscribe` 或 `ctx.serve`，在同一 Context 的任务中循环 `recv` |
| 重复发送到一个地址 | `let sender = bus.sender(&address);`，循环内用 `sender.send(value).await?` |
| 批量导出消息耗时 | 启用 `MessageTracing::Sampled`，在应用自己的 Tokio 任务里读取 [观测批次](docs/diagnostics.md#事件总线观测) |
| 每条消息独立处理 | `ctx.consumer(&address)?.handler(...)` 或自动回复的 `ctx.respond`。每个订阅默认串行，按需设置并发 |
| 延后回复、返回 headers | `ctx.request_consumer(&address)?.handler(...)` 或 `serve`，取出一次性的 `Reply` |
| 字节协议 | 可选的 `vertx-rs-codec` 适配器负责在边界编解码 |

消息类型从 `vertx_rs::eventbus` 导入。任务、部署、TCP、流、诊断和运行时配置分别在 `task`、`deployment`、`net`、`stream`、`diagnostics`、`runtime` 模块。

## 试用时注意

- `vx.spawn` 的任务独立于调用它的部署。部署级工作用 `ctx.spawn`。EventLoop 上的异步任务仍需及时让出线程。
- 应用负责关闭。业务需要退出时通过应用提供的通道通知外层。`run` 自动等待普通关闭，指定 TCP 服务排空时由应用显式等待 `close_with_drain`。丢弃所有者只发起关闭。
- 普通任务返回的业务错误交给等待者处理，分离的后台任务自行处理业务错误。
- 框架捕获异常时优先调用 `ctx.set_exception_handler(...)?` 注册的回调，缺省时调用 `VertxRuntime::builder().exception_handler(...)` 配置的实例回调。两者都没设置时用 `tracing` 记日志。[同步回调](docs/diagnostics.md#异常路由)在出错的线程上执行，必须快速返回。
- EventBus 仅限进程内。请求超时后，已入队的消息仍可能被处理。重试写操作前考虑幂等性。
- 可选的 `vertx-rs-axum` 适配器提供 HTTP/1.1 接入。独立应用可参考 [tests/downstream](https://github.com/stream-iori/vertx-rs/tree/main/tests/downstream)。

[学习路径](https://github.com/stream-iori/vertx-rs/blob/main/docs/getting-started.md) · [设计边界](https://github.com/stream-iori/vertx-rs/blob/main/docs/scope.md) · [完整文档](https://github.com/stream-iori/vertx-rs/blob/main/docs/index.md) · [Apache-2.0](https://github.com/stream-iori/vertx-rs/blob/main/LICENSE)
