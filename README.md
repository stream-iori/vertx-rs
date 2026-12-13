# vertx-rs

用 Rust 和 Tokio 实现的单进程 Vert.x 执行核心。适合小范围试用，公共 API 仍会调整。
需要 Rust 1.100.0 或更高版本，使用 Edition 2024。

```text
VertxRuntime             应用持有，负责创建、排空与关闭
└─ Vertx                 实例级任务、根部署、发送消息
   ├─ EventLoopContext   固定 EventLoop 线程，可跨 await 持有 Rc
   ├─ WorkerContext      共享 Worker 池，同一 Context 的 poll 和析构互斥
   └─ ContextHandle      从任意线程向指定 Context 提交任务
```

用 `runtime.vertx()` 或 `ctx.vertx()` 借用实例句柄。需要交给其他任务时可以克隆句柄。应用持有运行时并负责等待关闭。各类句柄的释放行为见[资源释放表](docs/lifecycle.md#丢弃句柄时会发生什么)。

## 运行示例

在仓库根目录运行，三个程序都会自行退出。

```sh
cargo run --example hello_world   # 在 EventLoop 上执行第一个任务
cargo run --example spawn         # 取得返回值，取消另一个任务
cargo run --example ping_pong     # 部署服务并收到 pong
```

[按学习顺序选择示例](examples/README.md) · [运行过程与预期结果](docs/examples.md)

## 接入应用

将应用与本仓库放在同一父目录。在应用的 `Cargo.toml` 中添加依赖。

```toml
[dependencies]
vertx-rs = { path = "../vertx-rs" }
tokio = { version = "1.54", features = ["rt", "macros", "time"] }
```

把以下代码保存为 `src/main.rs`，执行 `cargo run`，预期输出 `ping -> pong`。

```rust
use vertx_rs::{eventbus::RequestAddress, Result, VertxRuntime};

const PING: RequestAddress<(), &'static str> = RequestAddress::new("ping");

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::try_new()?;

    runtime.run(async |vertx| {
        let event_bus = vertx.event_bus();
        let deployment = vertx.deployer().start(async move |_| {
            event_bus.respond(&PING, |_| async { "pong" })?;
            Ok(())
        }).await?;

        let reply = vertx.event_bus().request(&PING, ()).await?;
        assert_eq!(reply, "pong");
        println!("ping -> {reply}");
        deployment.stop().await
    }).await
}
```

部署成功表示初始化已完成。这里的回复处理器已注册，可以直接发请求。常驻服务另用 [关键任务监督](docs/lifecycle.md#常驻服务) 等待业务就绪。需要自己保存状态或做退出清理时，实现 `Verticle` 的 `start(&EventLoopContext)` 和 `stop(&StopContext)`。后台任务由创建它的实例或部署管理。

## 如何选 API

用 `vertx.event_bus()` 获取实例的共享总线。在 Verticle 的 `start` 里可通过 `ctx.vertx().event_bus()` 获取同一总线。发送可以跨线程，注册消费者时自动绑定当前受管 Context。

| 需求 | 写法 |
|---|---|
| 受管异步任务 | `let job = ctx.spawn(async { 42 })?;` 提交任务，`job.await?` 得到 42。任务返回业务 Result 时再处理内层错误 |
| 具名闭包部署 | `vertx.deployer().name("scheduler").start(init).await?` |
| 常驻任务 | 在 `start` 里用 [`ctx.spawn_critical`](examples/supervisor.rs) 登记，业务初始化完成后调用 `ready.mark_ready()?` |
| 观察多个服务 | 每个部署提供 `wait_service_ready()` 和 `wait_service_exit()`。用 [FuturesUnordered](examples/service_group.rs) 同时观察，应用决定如何恢复 |
| 周期工作、超时 | 在受管任务里使用 `tokio::time`，用 `ctx.wait_for_stop_signal()` 等待停止信号 |
| 查看和停止部署 | [`vertx.deployments()` 和 `vertx.deployment(id)`](examples/deployment_management.rs) 返回可停止的部署句柄 |
| 只初始化 Worker | [`vertx.deployer().start_worker(start)`](examples/worker.rs)，闭包和 Future 都满足 `Send` |
| 多次请求同一地址 | [`event_bus.requester(&COUNT)`](examples/counter.rs) 复用地址、超时和请求头 |
| 发送前等待容量 | [`sender.reserve().await?`](examples/bounded_mailbox.rs) 预留一个空位，再构造并发送消息 |
| 从外部线程回派 | 保存 `let context_handle = ctx.handle();`，在其他线程调用 `context_handle.spawn(...)`。见[跨线程回派](examples/context_handle.rs) |
| 多个独立于部署的任务共享一个 Context | 用 `vertx.new_context()?` 创建一次，复用返回的 `ContextHandle` 提交任务 |
| 限制提交量 | [分组获取许可](examples/admission_limits.rs)，再提交任务。许可跟着实际工作释放 |
| 同步阻塞或长计算 | `ctx.spawn_blocking(f)?` 立即提交，按同一 Context 的提交顺序执行时选 `ctx.spawn_ordered_blocking(f)?` |
| 已知接收端的直接通信 | Tokio 的 `mpsc`、`oneshot`、`watch` |
| 按地址收消息，单个任务独占状态 | 在 `start` 调用 `event_bus.subscribe` 或 `event_bus.subscribe_requests`，在同一 Context 的任务中循环 `recv` 或使用 [`into_stream()`](examples/message_stream.rs) |
| 重复发送到一个地址 | `let sender = event_bus.sender(&address);`，循环内用 `sender.send(value).await?` |
| 批量导出消息耗时 | 启用 `MessageObservationMode::Sampled`，在应用自己的 Tokio 任务里读取 [观测批次](docs/diagnostics.md#事件总线观测) |
| 每条消息独立处理 | `event_bus.on_message(&address, ...)` 或自动回复的 `event_bus.respond`。每个订阅默认串行，按需设置并发 |
| 处理器捕获 `Rc` 等本地状态 | 在 EventLoop 上使用 `on_message_local`、`on_request_local` 或 `respond_local` |
| 延后回复、返回 headers | `event_bus.on_request(&address, ...)` 或 `subscribe_requests`，取出一次性的 `ReplySender`，可[观察请求取消](examples/request_cancellation.rs) |
| 字节协议 | 可选的 `vertx-rs-codec` 适配器负责在边界编解码 |

`ContextHandle` 从 `vertx_rs` 根目录导入。在受管回调里用 [`ContextHandle::try_current()?`](examples/deferred_reply.rs) 取得当前句柄。通过句柄提交的 Future 和输出都需要 `Send`。在 EventLoop 上使用 `Rc` 等本地状态时，直接用 `ctx.spawn(...)`。

消息类型从 `vertx_rs::eventbus` 导入。任务、部署、TCP、流、诊断和运行时配置分别在 `task`、`deployment`、`net`、`stream`、`diagnostics`、`runtime` 模块。

## 试用时注意

- `vertx.spawn` 的任务独立于调用它的部署。部署级工作用 `ctx.spawn`。EventLoop 上的异步任务仍需及时让出线程。
- 应用负责关闭。业务需要退出时通过应用提供的通道通知外层。`run` 自动等待普通关闭，指定 TCP 服务排空时由应用显式等待 `close_with_drain`。丢弃所有者只发起关闭。
- 普通任务返回的业务错误交给等待者处理，分离的后台任务自行处理业务错误。[异常回调](docs/diagnostics.md#异常路由) 通过 `ExceptionEvent` 提供错误、来源、阶段和执行身份。
- 框架捕获异常时优先调用 `ctx.set_exception_handler(...)?` 注册的回调，缺省时调用 `VertxRuntime::builder().exception_handler(...)` 配置的实例回调。两者都没设置时用 `tracing` 记日志。[同步回调](docs/diagnostics.md#异常路由)在出错的线程上执行，必须快速返回。
- EventBus 仅限进程内。请求超时后，已入队的消息仍可能被处理。重试写操作前考虑幂等性。
- 可选的 `vertx-rs-axum` 适配器提供 HTTP/1.1 接入。独立应用可参考 [tests/downstream](https://github.com/stream-iori/vertx-rs/tree/main/tests/downstream)。

[学习路径](https://github.com/stream-iori/vertx-rs/blob/main/docs/getting-started.md) · [设计边界](https://github.com/stream-iori/vertx-rs/blob/main/docs/scope.md) · [完整文档](https://github.com/stream-iori/vertx-rs/blob/main/docs/index.md) · [Apache-2.0](https://github.com/stream-iori/vertx-rs/blob/main/LICENSE)
