# 示例与共享状态

[返回文档索引](index.md) · [新手学习路径](getting-started.md)

核心示例可独立运行，无需外部服务，均通过可失败的 `build()` 创建实例，业务阶段最多等待 5 秒，
最后显式 `close().await`；业务和关闭同时失败时，通过 `LifecycleFailed` 保留两者。
核心示例共用 `support/mod.rs` 中的日志、超时和关闭处理。
成功关闭后，共用代码会检查部署、任务、消费者、队列及 blocking 活跃计数归零。

## 选择示例

### 入门

| 示例 | 场景 | 重点 API |
|---|---|---|
| [ping_pong](../examples/ping_pong.rs) | 部署一个服务，往返一次请求 | `consumer`、`handler`、`request` |
| [verticle_to_verticle](../examples/verticle_to_verticle.rs) | 一个部署通过 EventBus 调另一个部署 | `RequestAddress`、`request`、`reply` |
| [task_lifecycle](../examples/task_lifecycle.rs) | 分离等待者，单独取消一个消费任务 | `handler`、`TaskHandle::abort`、`Deployment::spawn` |

### 消息与背压

| 示例 | 场景 | 重点 API |
|---|---|---|
| [timers](../examples/timers.rs) | 定时广播三次心跳给两个订阅者 | `periodic`、`tick`、`publish` |
| [request_timeout](../examples/request_timeout.rs) | 超时后取出已入队的请求，再尝试回复 | `RequestOptions`、`Timeout`、`ReplyClosed` |
| [bounded_mailbox](../examples/bounded_mailbox.rs) | 满队列下三种发送策略 | `try_send`、`send`、`publish`、`PublishReport` |
| [pipeline](../examples/pipeline.rs) | 有限数据源 → 两个计算节点 → Worker 汇总 | `pipe_to`、`deploy_with`、`execute_blocking`、`run_on_context` |
| [deferred_reply](../examples/deferred_reply.rs) | 把类型化回复能力交给限量并发的后台任务 | `TypedReplyHandle`、`Response`、`Semaphore` |
| [eventbus_codec](../examples/eventbus_codec.rs) | 经由 EventBus 传输和校验字节 | `RequestAddress<Vec<u8>, Vec<u8>>`、`fail` |

### 生命周期与外部接入

| 示例 | 场景 | 重点 API |
|---|---|---|
| [deployment_rollback](../examples/deployment_rollback.rs) | 启动失败时回滚并定位清理失败的成员 | `deploy_with`、`DeploymentFailed`、`DeploymentCleanupFailed` |
| [nested_deployment](../examples/nested_deployment.rs) | 父部署等待 Worker 子部署清理 | Vertx::deploy_worker、DeploymentGroup::stop |
| [external_dispatch](../examples/external_dispatch.rs) | 选择派发目标及在途 Worker 操作采样 | run_on_context、DispatchTarget、Deployment::spawn、diagnostics |
| [graceful_shutdown](../examples/graceful_shutdown.rs) | 内部发起关闭，外部超时后继续等清理 | request_close、close、wait_closed、execute_blocking |
| [error_handling](../examples/error_handling.rs) | 业务拒绝和逐消息异常路由 | `fail`、`handler`、`set_exception_handler` |

### TCP 与 HTTP 示例

用 `serve_tcp` 启动普通 TCP 服务。库负责接收连接、限制并发和关闭服务，应用只写每条连接的处理逻辑。

```rust
use tokio::io::AsyncWriteExt;
use vertx_rs::{TcpConnection, TcpServerOptions, VertxError};

let server = vertx
    .serve_tcp(
        ([127, 0, 0, 1], 0).into(),
        TcpServerOptions::default(),
        async |mut connection: TcpConnection<'_>| {
            connection.write_all(b"hello\n").await
                .map_err(|error| VertxError::Other(error.to_string()))
        },
    )
    .await?;
```

端口 `0` 由系统分配，用 `server.local_addr()` 取得实际地址。处理器写完一行后返回，库关闭这条连接。`server.shutdown(grace).await` 停止服务并等待连接清理。

| 示例 | 场景 | 重点 API |
|---|---|---|
| [tcp_framed_request](../examples/tcp_framed_request.rs) | 在一条受管连接里按应用协议读写多帧 | `serve_tcp`、`LengthDelimitedCodec`、`TcpServer::shutdown` |
| [tcp_shared_listener](../examples/tcp_shared_listener.rs) | 两个部署共享端口，各自决定何时领取一条连接 | `listen_tcp`、`accept`、`spawn_local` |
| [axum_http1](../adapters/axum/examples/axum_http1.rs) | 两个服务共用一个 HTTP/1.1 端口并显式排空 | `ConnectInfo`、`Vertx::request_shutdown`、`wait_closed` |

## 运行方式

在仓库根目录运行示例，命令是 `cargo run --example <示例名>`。第一个 Verticle 用下面的命令运行。

```sh
cargo run --example ping_pong
```

独立的 Axum 适配 crate 提供共享端口的 HTTP/1.1 示例。

```sh
cargo run -p vertx-rs-axum --example axum_http1
```

需要内部日志时，可以指定级别和输出格式：

```sh
RUST_LOG=vertx_rs=debug cargo run --example pipeline
RUST_LOG=vertx_rs=debug LOG_FORMAT=json cargo run --example ping_pong
```

`LOG_FORMAT=json` 控制 tracing 日志格式；示例的业务说明仍通过普通文本打印。
示例包含结果断言，出现非预期结果会报错，不需要人工从日志猜测是否成功。

## ping_pong：一次请求和回复

```text
应用 ── request(&PING, ()) ──→ Pinger ── reply("pong") ──→ 应用
```

`Pinger::start` 用 `bus.consumer(&PING)?.handler(...)` 注册并启动消费任务。部署完成后应用用 `bus.request` 发起请求，输出 `ping -> pong`，再调用 `group.stop()`。 [逐步阅读](getting-started.md#1-部署一个-verticle)

## verticle_to_verticle：两个部署之间的请求

```text
应用 ── greet ──→ Greeter ── uppercase ──→ Uppercase
应用 ←── Hello, VERTX! ─────┘ ←── VERTX ──────────┘
```

先部署 `Uppercase`，再部署 `Greeter`。它们共享一个 EventLoop，各有自己的 Context。`Greeter` 的处理器等待大写请求的回复时，`Uppercase` 可以运行。输出 `Hello, VERTX!`。

## task_lifecycle：分离和取消任务

用 channel 在丢弃 `TaskHandle` 之后才放行任务，确认它仍运行到结束。向 `Counter` 发两次请求，得到计数 `1` 和 `2`。对 `handler` 返回的任务句柄调用 `abort()` 并等到 `TaskCancelled` 后，再请求 `COUNT` 得到 `NoConsumer`。`group.single_member()` 取得的成员仍可通过 `spawn()` 执行任务，最后用 `group.stop()` 停止整组。

## timers：定时广播

用 `HEARTBEAT` 注册两个消费者。`periodic(period, period)` 等一个周期后到达第一次 tick，此后按同一周期到期。应用用 `for` 等三次 tick，每次 `publish` 入队 2 条。取消定时器后，两边各读到 `[1, 2, 3]`。 [定时器](timers-and-config.md)

## request_timeout：超时和迟到回复

先创建外部消费者，暂缓接收。用 `bus.request_with` 发起带 `RequestOptions` 的请求并等到 `Timeout`，再从消费者取出同一条请求。`reply` 得到 `ReplyClosed`。这条时序由调用顺序保证，适合观察超时发生后的队列和回复状态。

## pipeline：配置、多实例与背压

```text
有限源 1..=5 ── pipe_to ──→ Hasher × 2 ── send ──→ Worker Collector
                            共享 HashConfig        Stream.take(5)
                                   │
                            execute_blocking
```

- 使用 `DeploymentOptions::config` 共享强类型 salt 配置，一次部署两个 Hasher。全部结果到达后，用 `DeploymentGroup::stop()` 结束两者。
- 从 Collector、Hasher 到 Source 依次部署，确保下游已注册。用 `MessageAddress` 在各阶段共用消息类型。
- 每个消息队列容量为 1。Collector 接收慢时，Hasher 等待 `send`，上游 `pipe_to` 也会等待空位。
- Hasher 用 `handler` 在 EventLoop 消费消息，把同步校验和计算交给 `execute_blocking`。Collector 在 Worker Context 用 `run_on_context` 启动消费任务。
- Collector 用 `take(5)` 定义结束条件。收集结果按 seed 排序，再在调用方复算校验。

预期看到 `deployed 2 hashers with shared salt=0x5a5a`、五组校验和和 `close=closed`。
两个 Hasher 可以并行，结果到达顺序可能和输入顺序不同。`execute_blocking` 的 FIFO 以来源 Context 为单位。
要稳定观察队列满和等待发送的过程，运行 [bounded_mailbox](#bounded_mailbox确定性观察满队列)。Future 组合器见 [Worker 与 Future 组合](worker-and-futures.md)。

## bounded_mailbox：确定性观察满队列

```text
容量 1 的 mailbox 已有消息 1
 ├─ try_send(2) → QueueFull
 ├─ send(3) → Pending → 取出 1 → 完成入队
 └─ publish(99) → 满队列丢弃
最终接收 [1, 3]
```

消费者使用外部 pull 模式。手动 poll send Future 后，检查 `waiting_senders=1`。
满队列时从 `publish` 返回的报告读到 `enqueued=0`、`dropped=1`。
取出消息后 send 才能完成。示例不使用 sleep，不依赖调度恰好出现队列满。

## deployment_rollback：失败实例也需要清理

```text
计划创建 3 个实例
  0：注册消费者 → start 成功 → 回滚时 stop 报错
  1：注册消费者 → start 失败 → 框架清理
  2：不再创建
```

第二个实例故意返回 `StartFailed`，第一个实例在回滚的 `stop` 中报错。检查 `DeploymentFailed` 的首错和回滚列表，用 `DeploymentCleanupFailed.deployment_id` 定位第一个实例。
示例确认只创建了两个实例、两者 `stop` 各执行一次、地址路由已注销。预期看到错误日志和回滚成员的 ID，最后退出码为 0。

## nested_deployment 父子部署

应用创建根部署 `Application`。其 `start` 用 `vertx.deploy_worker(...)` 启动直接子部署 `Lookup`，由 `Lookup` 通过类型化地址回复 `42`。
停止 `Application` 会等待 `Lookup` 清理完成。随后请求同一地址得到 `NoConsumer`。 [父子部署规则](lifecycle.md#父子部署)

## external_dispatch 外部派发

```text
外部 OS 线程 ── Vertx::run_on_context ──→ 实例级 EventLoop 任务
             └─ Deployment::spawn ─────→ 指定部署及其 EventLoop
部署内 ── run_on_context_with(Instance) → 实例级 EventLoop 任务
```

外部线程持有一份 `Vertx` 来提交实例级任务，通过 `Deployment` 定向派发，再把结果句柄交给异步调用方等待。`run_on_context` 把实例句柄传入闭包，在 EventLoop 上执行，部署 ID 为 `None`。
部署内部也能用 `run_on_context_with(DispatchTarget::Instance, ...)` 显式提交实例级任务。示例检查它拥有独立的 Context。
定向任务检查 Context ID、部署 ID 和实际 OS 线程，确认与启动时一致。停止部署后再向它派发会得到 `DeploymentTerminated`。
示例用通道暂时留住一次 blocking 操作。调用方在放行 Worker 之前，从 `diagnostics().threads` 读取任务、线程与 `started_at`，输出当前耗时。
主线程在 Tokio runtime 外 join 提交线程，并保留业务、关闭及 join 的错误。

## graceful_shutdown：超时停止等待，不停止清理

```text
实例任务 request_close() → 任务收到取消 → stop → Worker 清理等待 gate
外部 close().await → ShutdownTimeout → 放行 gate → wait_closed().await
```

部署任务和实例级任务就绪后，`run_on_context` 启动的任务用 `vertx.request_close()` 发出关闭请求。
`stop` 中的 blocking 闭包通过 channel 等待放行，外部调用 `close()` 达到配置的 `wait_timeout` 后得到 `ShutdownTimeout`。
等到协作任务退出且 blocking 已启动后，确认实例拒绝新业务。
随后放行 gate，确认清理结果为 42、`stop` 执行一次，并用 `wait_closed()` 确认全部执行器线程退出。

gate 的发送端在失败或业务超时时被丢弃，也能解除 Worker 的等待，不留下永久阻塞的清理操作。
这只是示例控制的可释放操作；框架不能强制中断任意 blocking 闭包。

## deferred_reply：显式移动响应能力

```text
三个请求 → 等处理名额 → recv → request.into_parts() → 受管任务
                                                  → blocking 计算
                                                  → reply_with() → 请求方
```

消费循环最多领取两个 `Semaphore` 许可，先取许可再接收和派发请求。循环拆出消息体、headers 和 `TypedReplyHandle`，交给任务用共享 Worker 池计算校验和。许可至少持有到阻塞计算真正结束。
计算使用 `execute_blocking_with(f, false)`，同一来源的两个任务拿到名额后可以并行。
调用方用 `bus.request_message_with` 得到 `Response`，检查响应体和应用显式返回的关联 header。预期看到 `job-0` 至 `job-2` 的结果，输出顺序由实际调度决定。

## eventbus_codec 字节编解码

两端共享 `RequestAddress<Vec<u8>, Vec<u8>>`。调用方把 `u32` 编码成四字节大端序，消费循环解码后将数值翻倍，再编码回复。示例验证 21 的回复解码为 42，三字节的请求返回 `RecipientFailure`。

## error_handling 业务拒绝与异常

```text
业务拒绝              → 请求方收到 RecipientFailure
service 上的 Err          → 订阅回调
service.fallback 上的 Err → 部署回调
清除部署回调后 panic      → 实例回调
随后正常请求          → 请求方收到 healthy
```

两个订阅通过 `handler` 运行同一个处理函数，`service` 单独配置订阅回调。发生 `Err` 或 panic 且回复句柄随消息释放时，请求方得到 `ReplyClosed`。
最后用正常请求验证消费者继续工作，每次异常只通知一个回调。
演示 panic 时默认 Rust panic hook 会打印 `expected message processing panic`，程序仍以退出码 0 结束。

## tcp_framed_request TCP 分帧与类型化请求

```text
TCP 字节 → 长度前缀分帧 → 解码 u32 → RequestAddress<u32, u32> → 编码回复
```

`serve_tcp` 为每条连接调用一次处理器。处理器用 `Framed` 在连接内循环读帧，每帧发一次 EventBus 请求。帧体为 4 字节，帧头使用大端 `u32` 长度。客户端拆分第一帧的长度前缀，并将余下字节和第二帧一起发送，验证 `21` 和 `7` 得到 `42` 和 `14`。
客户端退出后用 `server.shutdown(grace).await` 等到套接字和监听登记清理完成。

## tcp_shared_listener：手动接收 TCP 连接

第一个普通 Verticle 绑定 `127.0.0.1:0`，第二个用返回的实际地址加入。两个 Verticle 各用一个 `spawn_local`
任务接收一条连接并回显一个字节。示例内置客户端，向同一端口发送 `41` 和 `42`，并核对回显。
预期输出同一个本地地址和两个不同的 `EventLoopId`，端口及处理顺序由实际调度决定。

## axum_http1：在受管任务中运行 Axum Router

应用用 `serve_axum_with_options(&vertx, ...)` 启动第一个服务并配置连接异常回调。Verticle 用 `start` 收到的实例调用 `serve_axum(vertx, ...)`，加入同一地址。内置客户端发起 HTTP/1.1 请求，
路由读取 `ConnectInfo<SocketAddr>` 获取对端地址，检查 yield 前后的 EventLoop，并用 EventLoop ID 作为响应。
预期看到同一个地址分别返回两个不同的 `EventLoopId`。示例把两个 `TcpServer` 一起交给 `Vertx::request_shutdown()`，用 `Vertx::wait_closed()` 等待实例清理和线程退出。

应用和 Verticle 可通过 `TcpServerOptions` 设置连接上限和服务异常回调。

```rust
let options = TcpServerOptions::default()
    .with_max_connections_per_address(std::num::NonZeroUsize::new(256).unwrap())
    .with_exception_handler(|error| eprintln!("{error}"));
let server = vertx_rs_axum::serve_axum_with_options(&vertx, addr, router, options).await?;
```

共享地址的服务使用相同的连接上限，各自可以设置异常回调。可将 `TcpServer` 交给部署外的任务等待关闭。
[连接限额与线程归属](execution-model.md#受管-tcp-服务) · [关闭顺序](lifecycle.md#关闭实例与服务)

## 共享状态

`handler` 的闭包可以保存计数等消费状态。要在同一 EventLoop 的多个本地任务间共享状态，可用 `Rc<Cell<_>>` 或 `Rc<RefCell<_>>`，在 `.await` 前结束 `RefCell` 借用。跨部署可用 EventBus 协调。 [消费任务示例](../examples/task_lifecycle.rs) · [受管任务](lifecycle.md#受管任务)

## 相关主题

[生命周期与关闭](lifecycle.md)、[EventBus](eventbus.md)、[背压传输](streams.md)、[原生 Worker 调度与 Future 组合](worker-and-futures.md)。
