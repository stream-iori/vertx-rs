# vertx-rs

用 Rust 和 Tokio 实现的单进程 Vert.x 执行核心。适合小范围试用，公共 API 仍会调整。
需要 Rust 1.100.0 或更高版本，使用 Edition 2024。

```text
应用                     决定部署顺序、任务退出策略和关闭时机
└─ Vertx                 实例级任务、根部署、共享 EventBus、显式关闭
   ├─ EventLoopContext   固定 EventLoop 线程，可跨 await 持有 Rc
   ├─ ContextHandle      从任意线程向指定 Context 提交任务
   └─ BlockingExecutor   在默认或具名阻塞池执行同步闭包，保留来源 Context
```

应用用 `Vertx::try_new()?` 或 `Vertx::builder().build()?` 创建实例，结束时等待 `vertx.close().await`。克隆的句柄和 `ctx.vertx()` 指向同一实例。丢弃句柄只释放引用，仍在运行的任务可能继续持有实例。见[资源释放表](docs/lifecycle.md#丢弃句柄时会发生什么)。

## 运行示例

在仓库根目录运行，三个程序都会自行退出。

```sh
cargo run --example spawn       # 取得第一个任务的问候，取消第二个任务
cargo run --example ping_pong   # 部署服务并收到 pong
cargo run --example counter     # 两次累加，依次收到 3 和 7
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
use vertx_rs::{EventLoopContext, Result, Verticle, Vertx, eventbus::RequestAddress};

const PING: RequestAddress<(), &'static str> = RequestAddress::new("ping");

struct Ping;

impl Verticle for Ping {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        ctx.event_bus()
            .consumer(&PING)?
            .register(|request| request.reply("pong"))?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    // deploy 等到 start 完成，服务已经可以接收请求。
    let service = vertx.deploy(Ping).await?;
    let reply = vertx.event_bus().request(&PING, ()).await?;
    assert_eq!(reply, "pong");
    println!("ping -> {reply}");
    service.stop().await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
```

应用先保存 `run(&vertx).await` 的结果，保证业务返回错误时也会执行关闭。这里的 `run` 是示例自己的业务函数。`result.and(closed)` 优先返回业务错误。需要同时保留两种错误时，见[综合示例的关闭处理](examples/support/mod.rs)。

部署成功表示 `start` 已完成，示例中的处理器已注册。框架会在停止部署时注销消费者。需要等待业务资源释放时，给 `Verticle` 实现 [`stop`](examples/graceful_shutdown.rs)。应用通过 [`vertx_rs::task::TaskHandle`](docs/lifecycle.md#受管任务) 等待后台任务的结果。

## 如何选 API

应用用 `vertx.event_bus()`，Verticle 在 `start` 中用 `ctx.event_bus()`。两者获取同一实例的共享总线。发送可以跨线程，注册消费者时自动绑定当前受管 Context。

### 消息通信

回调统一用 `event_bus.consumer(&address)?.register(...)?` 注册。地址决定回调收到的类型。要自己控制何时取下一条消息，用 `event_bus.consumer(&address)?.receiver()?`。

| 想做什么 | 发送方 | 接收方 |
|---|---|---|
| 发给一个订阅者 | `send(...).await` 等待入队 | 回调收到 `Message<T>` |
| 广播给所有订阅者 | `publish(...)` 返回入队和丢弃数 | 回调收到 `Message<T>` |
| 请求一个结果 | `request(...).await` 等待回复 | 回调收到 `Request<Q, R>`，调用 `reply` 或 `fail` |

[消息通信详解](docs/eventbus.md) · [请求示例](examples/ping_pong.rs) · [广播示例](examples/timers.rs)

| 进阶需求 | 写法 |
|---|---|
| 记住上次请求的结果 | 在[计数器](examples/counter.rs)的回调中累加，直接用 `request.reply(total)` 回复 |
| 多次请求同一地址 | [`event_bus.requester(&ADD)`](examples/counter.rs) 复用地址、超时和请求头 |
| 邮箱已满 | [`send().await` 等待空位，`try_send` 立即返回原值](examples/admission_limits.rs) |
| 已知接收端的直接通信 | Tokio 的 `mpsc`、`oneshot`、`watch` |
| 按地址收消息，单个任务独占状态 | 在 `start` 调用 `event_bus.consumer(&address)?.receiver()?`，在同一 Context 的任务中循环 `recv` 或使用 [`into_stream()`](examples/message_stream.rs) |
| 重复发送到一个地址 | `let sender = event_bus.sender(&address);`，单发用 `sender.send(value).await?`，广播用 `sender.publish(value)?` |
| 自定义邮箱容量 | [`event_bus.consumer(&address)?.queue_capacity(1).receiver()?`](examples/admission_limits.rs) |
| 跨服务关联业务日志 | 应用在 headers 里传递 [`correlation-id`](examples/deferred_reply.rs)，接收方在自己的任务中记录日志 |
| 处理器捕获 `Rc` 等本地状态 | 用 [EventLoop 的 `ctx.event_bus().consumer(&address)?.register(...)?`](examples/local_state.rs)，也可以在同一 Context 通过 `vertx.event_bus()` 注册 |
| 延后回复、返回 headers | 从 `Request` 取出一次性的 `ReplySender`，可[感知调用方超时](examples/request_timeout.rs) |
| 字节协议 | 可选的 `vertx-rs-codec` 适配器负责在边界编解码 |

### 任务与部署

| 需求 | 写法 |
|---|---|
| 受管异步任务 | `let job = ctx.spawn(async { 42 })?;` 提交任务，`job.await?` 得到 42。任务返回业务 Result 时再处理内层错误 |
| 具名部署 | `vertx.deployment_builder().name("scheduler").deploy(Scheduler).await?` |
| 周期工作、超时 | 在受管任务里使用 `tokio::time`，用 `ctx.wait_for_stop_signal()` 等待停止信号 |
| 查看和停止部署 | [`vertx.deployments()` 和 `vertx.deployment(id)`](examples/deployment_management.rs) 返回可停止的部署句柄 |
| 启动子部署 | [`ctx.deployment_builder().name("lookup").deploy(Lookup)`](examples/deployment_management.rs)，停止父部署时一起清理 |
| 从外部线程回派 | 保存 `let context_handle = ctx.handle();`，在其他线程调用 `context_handle.spawn(...)`。见[跨线程回派](examples/context_handle.rs) |
| 多个独立于部署的任务共享一个 Context | 用 `vertx.new_context()?` 创建一次，复用返回的 `ContextHandle` 提交任务 |
| 限制排队数量 | [文件与指令分开收](examples/admission_limits.rs)，文件队列满时拒绝新文件，仍可接收继续指令 |
| 同步阻塞或长计算 | `ctx.spawn_blocking(f)?` 提交到独立阻塞池，池满立即返回 `Overloaded` |
| 隔离业务或按顺序执行 | 启动时注册[具名阻塞池](docs/timers-and-config.md#阻塞工作)，用 `ctx.blocking_executor("writer")?.spawn(f)?` 提交 |

`ContextHandle` 从 `vertx_rs` 根目录导入。在受管回调里用 [`ContextHandle::try_current()?`](examples/deferred_reply.rs) 取得当前句柄。通过句柄提交的 Future 和输出都需要 `Send`。在 EventLoop 上使用 `Rc` 等本地状态时，直接用 `ctx.spawn(...)`。

消息类型从 `vertx_rs::eventbus` 导入。任务、部署、TCP、流、诊断和运行时配置分别在 `task`、`deployment`、`net`、`stream`、`diagnostics`、`runtime` 模块。

## 试用时注意

- `vertx.spawn` 的任务独立于调用它的部署。部署级工作用 `ctx.spawn`。EventLoop 上的异步任务仍需及时让出线程。
- 应用负责关闭。业务可通过通道通知应用退出。需要排空指定 TCP 服务时用 `vertx.close_with_drain(&services, grace).await`。在本实例的受管任务中等待实例关闭会返回 `WouldDeadlock`。
- 普通任务返回的业务错误交给等待者处理，分离的后台任务自行处理业务错误。[异常回调](docs/diagnostics.md#异常路由) 通过 `ExceptionEvent` 提供错误、来源、阶段和执行身份。
- 默认隔离受管 panic。用 `event.error.trace()` 读取出错位置和堆栈。需要终止进程的应用可在启动时调用 `vertx_rs::diagnostics::enable_process_abort_on_panic()`。见[异常策略与 Release 行号](docs/diagnostics.md#定位异常与选择退出策略)。
- 框架捕获异常时优先调用 `ctx.set_exception_handler(...)?` 注册的回调，缺省时调用 `Vertx::builder().exception_handler(...)` 配置的实例回调。两者都没设置时用 `tracing` 记日志。[同步回调](docs/diagnostics.md#异常路由)在出错的线程上执行，必须快速返回。
- EventBus 仅限进程内。请求超时后，已入队的消息仍可能被处理。重试写操作前考虑幂等性。
- 可选的 `vertx-rs-axum` 适配器提供 HTTP/1.1 接入。独立应用可参考 [tests/downstream](https://github.com/stream-iori/vertx-rs/tree/main/tests/downstream)。

[学习路径](https://github.com/stream-iori/vertx-rs/blob/main/docs/getting-started.md) · [设计边界](https://github.com/stream-iori/vertx-rs/blob/main/docs/scope.md) · [完整文档](https://github.com/stream-iori/vertx-rs/blob/main/docs/index.md) · [Apache-2.0](https://github.com/stream-iori/vertx-rs/blob/main/LICENSE)
