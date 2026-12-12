# 示例与共享状态

[返回文档索引](index.md) · [新手学习路径](getting-started.md)

核心示例可独立运行，无需外部服务，均通过可失败的 `build()` 创建实例，业务阶段最多等待 5 秒，
最后显式 `close().await`；业务和关闭同时失败时，通过 `LifecycleFailed` 保留两者。
核心示例的 `main` 配置实例，`run` 展开演示流程，`support/mod.rs` 集中处理日志、超时和关闭。
成功关闭后，共用代码会检查部署、任务、消费者、队列及 blocking 活跃计数归零。

编解码示例在独立包中，用 `cargo run -p vertx-rs-codec --example <示例名>` 运行。

## 选择示例

### 入门

| 示例 | 场景 | 重点 API |
|---|---|---|
| [ping_pong](../examples/ping_pong.rs) | 部署一个服务，往返一次请求 | `respond`、`request` |
| [verticle_to_verticle](../examples/verticle_to_verticle.rs) | 一个部署通过 EventBus 调另一个部署 | 显式回复、自动回复、类型化调用 |
| [task_lifecycle](../examples/task_lifecycle.rs) | 分离任务等待者，单独注销一个订阅 | `Subscription::unregister`、`spawn_local` |

### 消息与背压

| 示例 | 场景 | 重点 API |
|---|---|---|
| [message_traces](../examples/message_traces.rs) | 循环发送，应用异步导出 1/1024 采样的观测记录 | `sender`、`message_tracing`、`take_message_traces` |
| [counter](../examples/counter.rs) | 单个受管任务独占计数器 | `serve`、`recv`、`reply` |
| [supervisor](../examples/supervisor.rs) | 同时等待邮箱、时钟和停止信号 | `subscribe`、`select!`、`stopping` |
| [typed_service](../examples/typed_service.rs) | 自动回复返回领域结果 | `respond_with`、`with_max_in_flight` |
| [timers](../examples/timers.rs) | 定时广播三次心跳给两个订阅者 | `interval_at`、`until_stopping`、`publish` |
| [request_timeout](../examples/request_timeout.rs) | 超时后取出已入队的请求，再尝试回复 | `RequestOptions`、`Timeout`、`ReplyClosed` |
| [bounded_mailbox](../examples/bounded_mailbox.rs) | 满队列时单发等待，广播跳过 | `send`、`publish`、`PublishReport` |
| [pipeline](../examples/pipeline.rs) | 有限数据源 → 两个计算节点 → Worker 汇总 | `send`、`deploy_many`、`execute_blocking`、`handler` |
| [deferred_reply](../examples/deferred_reply.rs) | 在同一个 EventLoop 上等待，再带关联 header 回复 | `Reply`、`ResponseMessage`、`tokio::time::sleep` |
| [eventbus_bytes](../adapters/codec/examples/eventbus_bytes.rs) | 经由 EventBus 传输和校验字节 | `RequestAddress<Vec<u8>, Vec<u8>>`、`fail` |
| [eventbus_codec](../adapters/codec/examples/eventbus_codec.rs) | 应用边界处理二进制报价协议 | 版本和长度校验、`RequestAddress<QuoteRequest, Quote>` |

### 生命周期与外部接入

| 示例 | 场景 | 重点 API |
|---|---|---|
| [deployment_rollback](../examples/deployment_rollback.rs) | 启动失败时回滚并定位清理失败的成员 | `deploy_many`、`DeploymentFailed`、`DeploymentCleanupFailed` |
| [nested_deployment](../examples/nested_deployment.rs) | 父部署等待 Worker 子部署清理 | Vertx::deploy_worker、DeploymentGroup::stop |
| [external_dispatch](../examples/external_dispatch.rs) | 外部线程派发两次回调，通过 EventBus 请求 Verticle 并采样在途 Worker 操作 | `run_on_context`、`EventBus::request`、`diagnostics` |
| [graceful_shutdown](../examples/graceful_shutdown.rs) | 业务发信号，应用发起关闭，超时后继续等待清理 | `run_on_context`、`close`、`closed`、`execute_blocking` |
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
| [tcp_framed_request](../adapters/codec/examples/tcp_framed_request.rs) | 在一条受管连接里按应用协议读写多帧 | `serve_tcp`、`LengthDelimitedCodec`、`TcpServer::shutdown` |
| [tcp_shared_listener](../examples/tcp_shared_listener.rs) | 两个部署共享端口，各自决定何时领取一条连接 | `listen_tcp`、`accept`、`spawn_local` |
| [axum_http1](../adapters/axum/examples/axum_http1.rs) | 两个服务共用一个 HTTP/1.1 端口并显式排空 | `ConnectInfo`、`VertxRuntime::close_with_drain` |

## 运行方式

在仓库根目录运行核心示例，命令是 `cargo run --example <示例名>`。第一个 Verticle 用下面的命令运行。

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

`Pinger::start` 用 `bus.respond(&PING, ...)` 注册并启动消费任务。部署完成后应用用 `bus.request` 发起请求，输出 `ping -> pong`，再调用 `group.stop()`。 [逐步阅读](getting-started.md#1-部署一个-verticle)

## verticle_to_verticle：两个部署之间的请求

```text
应用 ── greet ──→ Greeter ── uppercase ──→ Uppercase
应用 ←── Hello, VERTX! ─────┘ ←── VERTX ──────────┘
```

先部署 `Uppercase`，再部署 `Greeter`。它们共享一个 EventLoop，各有自己的 Context。`Greeter` 先去掉姓名两端的空白，再把大写结果拼成问候语。`Greeter` 的处理器等待大写请求的回复时，`Uppercase` 可以运行。输出 `Hello, VERTX!`。

## task_lifecycle：分离任务与注销订阅

向 `counter.detach_task` 发请求。同步 handler 用 `spawn_local` 提交子任务后立即丢弃 `TaskHandle`，由同一 EventLoop 上的子任务回包，确认它仍能执行。向 `COUNT` 发两次请求，得到计数 `1` 和 `2`。再请求 `counter.unregister_count`，等它注销 `COUNT` 订阅并回复。此时请求 `COUNT` 得到 `NoConsumer`，请求 `HEALTH` 仍得到 `ready`。最后用 `group.stop()` 停止整组。

## timers：定时广播

Verticle 在 `start` 中注册 `HEARTBEAT` 的两个订阅。受管任务用 `interval_at` 延迟首轮、跳过错过的节拍，每次触发各广播一条消息。应用分别向 `heartbeat.monitor` 和 `heartbeat.audit` 发请求，等两个订阅各自攒齐 `[1, 2, 3]` 并回包，确认广播任务正常结束。 [定时器](timers-and-config.md)

## request_timeout：超时和迟到回复

用 `deploy(...).await` 等待 `LookupService::start` 注册好消费者，再发请求。第一条请求进入串行回调后向独立地址请求放行。调用方确认第一条已开始，再用 `bus.request_with` 发起第二条带超时的请求。收到 `Timeout` 后通过 `lookup.release` 放行第一条。第二条随后交给回调，调用方通过 `lookup.late_reply` 核对迟到回复返回了 `ReplyClosed`。

## pipeline：配置、多实例与背压

```text
有限源 1..=5 ── send().await ──→ Hasher × 2 ── send().await ──→ Worker Collector
                                  使用同一个 salt               handler 收集 5 条
                                         │
                                  execute_blocking
```

- `deploy_many(2, move |_| Hasher { salt })` 用同一个 salt 创建两个 Hasher。全部结果到达后，用 `DeploymentGroup::stop()` 结束两者。
- 从 Collector、Hasher 到 Source 依次部署，确保下游已注册。用 `MessageAddress` 在各阶段共用消息类型。
- 每个消息队列容量为 1，Hasher 的在途上限也为 1。Collector 接收慢时，Hasher 的 `send().await` 等结果邮箱空位。Hasher 的邮箱也可能随之填满，Source 就在发送循环里等当前消息入队。
- Hasher 用异步 `handler` 在 EventLoop 消费消息，把同步校验和计算交给 `execute_blocking`。Collector 在 Worker Verticle 的 `start` 里用 `handler` 注册同步回调。
- 应用请求 `results.collect`。Collector 攒齐五条结果后回包，应用按 seed 排序并复算校验。

预期看到 `deployed 2 hashers with shared salt=0x5a5a`、五组校验和和 `close=closed`。
两个 Hasher 可以并行，结果到达顺序可能和输入顺序不同。`execute_blocking` 的 FIFO 以来源 Context 为单位。
要稳定观察队列满和等待发送的过程，运行 [bounded_mailbox](#bounded_mailbox确定性观察满队列)。Future 组合器见 [Worker 与 Future 组合](worker-and-futures.md)。

## bounded_mailbox：确定性观察满队列

```text
回调暂停处理消息 0，容量为 1 的邮箱中已有消息 1
 ├─ publish(99) → 满队列丢弃
 └─ bus.send(&MAILBOX, 2) → Pending → 放行回调并取出 1 → 完成入队
最终接收 [1, 2]
```

`Mailbox::start` 注册容量为 1 的消费者。消息 0 的回调向独立地址请求放行。调用方发送消息 1，等它占住唯一的邮箱位置。此时广播报告 `enqueued=0`、`dropped=1`。
`try_join!(biased; ...)` 先推进消息 2 的发送，再检查 `waiting_senders=1`，然后请求 `mailbox.release` 放行消息 0 的回调。消费者取出消息 1 后，消息 2 入队。最后请求 `mailbox.observed`，确认实际处理顺序为 `[0, 1, 2]`。

## deployment_rollback：失败实例也需要清理

```text
计划创建 3 个实例
  0：注册消费者 → start 成功 → 回滚时 stop 报错
  1：注册消费者 → start 失败 → 框架清理
  2：不再创建
```

`deploy_many` 把从 0 开始的序号传给构造闭包。第二个实例故意返回 `StartFailed`，第一个实例在回滚的 `stop` 中报错。检查 `DeploymentFailed` 的首错和回滚列表，用 `DeploymentCleanupFailed.deployment_id` 定位第一个实例。
示例确认只创建了两个实例、两者 `stop` 各执行一次、地址路由已注销。预期看到错误日志和回滚成员的 ID，最后退出码为 0。

## nested_deployment 父子部署

应用创建根部署 `Application`。其 `start` 用 `vertx.deploy_worker(...)` 启动直接子部署 `Lookup`，由 `Lookup` 通过类型化地址回复 `42`。
停止 `Application` 会等待 `Lookup` 清理完成。随后请求同一地址得到 `NoConsumer`。 [父子部署规则](lifecycle.md#父子部署)

## external_dispatch 外部派发

```text
外部 OS 线程 ── run_on_context × 2 → 同一 EventLoop 上的两个实例级 Context
             └─ EventBus::request ─→ Verticle 在所属 Context 处理请求
```

调用方在单线程 Tokio runtime 上从同一个外部 OS 线程派发两次短回调。`run_on_context` 返回 `()`，示例请求 `service.callbacks` 获取两次回调的执行信息，核对实际线程相同、Context ID 不同。
`service.inspect` 的回复包含 Context、部署与实际 OS 线程信息，服务在回包前核对与启动时一致。部署停止后，请求该地址得到 `NoConsumer`。
目标部署停止之前，向 `service.blocking` 发请求，由处理器启动 blocking 操作并用通道等待放行。调用方通过 `service.blocking_started` 确认 Worker 已进入闭包，再从 `diagnostics().threads` 读取任务、线程与 `started_at`。采样后用同步通道放行 Worker。

## graceful_shutdown：超时停止等待，不停止清理

```text
业务回调 → oneshot 通知应用 → drop(runtime.close()) → 任务收到停止信号 → stop → Worker 等待放行
外部 timeout(..., runtime.closed()) → 等待超时 → 放行清理 → runtime.closed().await
```

调用方先通过 EventBus 取得 `TaskHandle` 并确认任务就绪，再用 `run_on_context` 派发回调通知应用。应用调用 `runtime.close()`，用 `stopping().await` 观察实例收到停止信号，并最终用 `closed().await` 确认关闭完成。
`stop` 中的 blocking 闭包通过 channel 等待放行。外部等待 `TaskHandle` 完成，并通过独立信号确认 blocking 已启动，再用 `tokio::time::timeout` 限制本次关闭等待，并确认实例拒绝新业务。
随后放行 gate，确认清理结果为 42、`stop` 执行一次，并用 `closed()` 确认全部执行器线程退出。

gate 的发送端在失败或业务超时时被丢弃，也能解除 Worker 的等待，不留下永久阻塞的清理操作。
这只是示例控制的可释放操作；框架不能强制中断任意 blocking 闭包。

## deferred_reply：定时延迟回复

```text
一条请求 → handler 拆出回复句柄 → 异步等待 100 ms → reply_with()
```

回调从 `Request` 拆出正文、headers 和 `Reply`，保留回复句柄并用 `tokio::time::sleep(...).await` 等待 100 ms。等待时让出线程，时间到后在同一个 EventLoop 线程恢复，把正文转成大写，再带关联 header 回复。
调用方用 `bus.request_message_with` 得到 `ResponseMessage`，检查回复正文和关联 header。预期输出 `job-0: ALPHA`。

## eventbus_bytes 传输字节

两端共享 `RequestAddress<Vec<u8>, Vec<u8>>`，`RequestAdapter::new(...)` 为两端选择字节直通 codec。消费任务内解析四字节大端格式。示例验证 21 的回复解码为 42，三字节的请求返回 `RecipientFailure`。在 TCP 边界编解码并直接投递业务类型的写法见 [tcp_framed_request](#tcp_framed_request-tcp-分帧与类型化请求)。

## eventbus_codec 批量商品报价

适配器通过 `RequestAdapter::with_codecs(...)` 绑定报价协议。请求 codec 校验版本、条目数和长度，并解码为 `QuoteRequest`。`handler` 调用 `QuoteService` 按商品编号和数量计算报价并显式回复，再由适配器编码总件数和总价。示例验证 5 件商品共 3948 分，错误版本和截断请求在应用边界被拒绝，未知商品和零数量由目录返回业务错误。

## error_handling 业务拒绝与异常

```text
业务拒绝              → 请求方收到 RecipientFailure
service 上的 Err          → 订阅回调
service.fallback 上的 Err → 部署回调
清除部署回调后 panic      → 实例回调
随后正常请求          → 请求方收到 healthy
```

两个订阅通过 `handler` 运行同一个处理函数，`service` 单独配置订阅回调。发生 `Err` 或 panic 且回复句柄随消息释放时，请求方得到 `ReplyClosed`。
每次异常后，向同一个消费者发健康请求。收到回复后检查记录，确认消费者继续工作且只记录了一次预期异常。
演示 panic 时默认 Rust panic hook 会打印 `expected message processing panic`，程序仍以退出码 0 结束。

## tcp_framed_request TCP 分帧与类型化请求

```text
TCP 字节 → 长度前缀分帧 → 解码 u32 → RequestAddress<u32, u32> → 编码回复
```

`serve_tcp` 为每条连接调用一次处理器。处理器用 `Framed` 在连接内循环读帧，每帧发一次 EventBus 请求。帧体为 4 字节，帧头使用大端 `u32` 长度。客户端拆分第一帧的长度前缀，并将余下字节和第二帧一起发送，验证 `21` 和 `7` 得到 `42` 和 `14`。
客户端退出后用 `server.shutdown(grace).await` 等到套接字和监听登记清理完成。

## tcp_shared_listener：手动接收 TCP 连接

第一个普通 Verticle 绑定 `127.0.0.1:0`，应用向它请求实际地址，再用同一个地址部署第二个 Verticle。两个 Verticle 各用一个 `spawn_local`
任务接收一条连接并回显一个字节。示例内置客户端，向同一端口发送 `41` 和 `42`，并核对回显。
预期输出同一个本地地址和两个不同的 `EventLoopId`，端口及处理顺序由实际调度决定。

## axum_http1：在受管任务中运行 Axum Router

应用用 `serve_axum_with_options(vertx, ...)` 启动第一个服务并配置连接异常回调。Verticle 用 `start` 收到的实例调用 `serve_axum(vertx, ...)`，加入同一地址。内置客户端发起 HTTP/1.1 请求，
路由读取 `ConnectInfo<SocketAddr>` 获取对端地址，检查 yield 前后的 EventLoop，并用 EventLoop ID 作为响应。
预期看到同一个地址分别返回两个不同的 `EventLoopId`。示例把两个 `TcpServer` 一起交给 `VertxRuntime::close_with_drain(...).await`，等待服务排空、实例清理和线程退出。

应用和 Verticle 可通过 `TcpServerOptions` 设置连接上限和服务异常回调。

```rust
let options = TcpServerOptions::default()
    .with_max_connections_per_address(std::num::NonZeroUsize::new(256).unwrap())
    .with_exception_handler(|error| eprintln!("{error}"));
let server = vertx_rs_axum::serve_axum_with_options(vertx, addr, router, options).await?;
```

共享地址的服务使用相同的连接上限，各自可以设置异常回调。可将 `TcpServer` 交给部署外的任务等待关闭。
[连接限额与线程归属](execution-model.md#受管-tcp-服务) · [关闭顺序](lifecycle.md#关闭实例与服务)

## 共享状态

`handler` 的闭包可以保存计数等消费状态。要和同一 EventLoop 的本地任务共享状态，可在 `handler_local` 中使用 `Rc<Cell<_>>` 或 `Rc<RefCell<_>>`。异步回调里的 `RefCell` 借用应在 `.await` 前结束。跨部署可用 EventBus 协调。 [消费任务示例](../examples/task_lifecycle.rs) · [受管任务](lifecycle.md#受管任务)

## 相关主题

[生命周期与关闭](lifecycle.md)、[EventBus](eventbus.md)、[背压传输](streams.md)、[原生 Worker 调度与 Future 组合](worker-and-futures.md)。
