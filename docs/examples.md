# 示例与共享状态

[返回文档索引](index.md)

核心示例可独立运行，无需外部服务，均通过可失败的 `build()` 创建实例，业务阶段最多等待 5 秒，
最后显式 `close().await`；业务和关闭同时失败时，通过 `LifecycleFailed` 保留两者。
三个综合示例使用两个 EventLoop 和两个 Worker，共享 TCP 示例使用两个 EventLoop 和一个 Worker。
核心示例共用 `support/mod.rs` 中的日志、超时和关闭处理。
成功关闭后，共用代码会检查部署、任务、消费者、队列及 blocking 活跃计数归零。

## 选择示例

### 入门与综合示例

| 示例 | 场景 | 重点 API |
|---|---|---|
| [ping_pong](../examples/ping_pong.rs) | 请求服务、类型化心跳和两个观察者 | `vertx.event_bus()`、`sleep`、`periodic`、request/reply/fail |
| [pipeline](../examples/pipeline.rs) | 有限数据源 → 两个校验节点 → Worker 汇总 | `spawn_local`、`run_on_context`、DeploymentGroup、pipe_to、blocking |
| [verticle_to_verticle](../examples/verticle_to_verticle.rs) | 类型化服务组合与单独取消消费任务 | RequestAddress、try_join_all、join_all、select_ok、TaskHandle |

### 消息与背压

| 示例 | 场景 | 重点 API |
|---|---|---|
| [bounded_mailbox](../examples/bounded_mailbox.rs) | 满队列下三种发送策略 | ConsumerOptions、try_send、send、publish、diagnostics |
| [deferred_reply](../examples/deferred_reply.rs) | 把类型化回复能力交给后台任务 | into_parts、TypedReplyHandle、spawn_local、reply_with |
| [eventbus_codec](../examples/eventbus_codec.rs) | 经由 EventBus 传输和校验字节 | Vec<u8>、to_be_bytes、from_be_bytes、fail |

### 生命周期与外部接入

| 示例 | 场景 | 重点 API |
|---|---|---|
| [deployment_rollback](../examples/deployment_rollback.rs) | 第二个实例启动失败，整批回滚 | deploy_with、stop、DeploymentFailed |
| [nested_deployment](../examples/nested_deployment.rs) | 父部署等待 Worker 子部署清理 | Vertx::deploy_worker、DeploymentGroup::stop |
| [external_dispatch](../examples/external_dispatch.rs) | 外部派发及在途 Worker 操作采样 | Vertx::run_on_context、Deployment::spawn、diagnostics |
| [graceful_shutdown](../examples/graceful_shutdown.rs) | 内部发起关闭，外部超时后继续等清理 | request_close、close、wait_closed、execute_blocking |
| [error_handling](../examples/error_handling.rs) | 业务拒绝和逐消息异常路由 | fail、MessageProcessing::run、set_exception_handler |

### TCP 与 HTTP 示例

| 示例 | 场景 | 重点 API |
|---|---|---|
| [tcp_shared_listener](../examples/tcp_shared_listener.rs) | 两个 EventLoop 共用一个 TCP 端口并回显 | listen_tcp、local_addr、accept、spawn_local |
| [tcp_framed_request](../examples/tcp_framed_request.rs) | TCP 分帧后发起类型化请求 | TcpConnection、LengthDelimitedCodec、RequestAddress |
| [axum_http1](../adapters/axum/examples/axum_http1.rs) | 两个服务共用一个 HTTP/1.1 端口并显式排空 | ConnectInfo、Vertx::request_shutdown、wait_closed |

## 运行方式

在仓库根目录执行：

```sh
cargo run --example ping_pong
cargo run --example pipeline
cargo run --example verticle_to_verticle
cargo run --example bounded_mailbox
cargo run --example deployment_rollback
cargo run --example external_dispatch
cargo run --example graceful_shutdown
cargo run --example deferred_reply
cargo run --example eventbus_codec
cargo run --example error_handling
cargo run --example tcp_shared_listener
cargo run --example nested_deployment
cargo run --example tcp_framed_request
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

## ping_pong：请求与心跳广播

```text
main ── request ──→ Pinger（Rc<Cell> 状态）── reply ──→ main
                         │
                     periodic × 3
                         │ publish
                    ┌────┴────┐
                  monitor    audit
```

- 两个观察者先注册，随后启动生产者。三者共享 `MessageAddress<u32>`，两个观察者分别收集 `[1, 2, 3]`。
- 在 start 中创建 timer 和 bus，再直接移入心跳任务。三次 tick 后显式取消 Periodic。该任务结束不会撤销 Pinger，之后仍能请求服务。
- 正常请求返回 `pong#1` 和响应 headers；非法输入返回 `RecipientFailure`。
- 慢请求使用从 `start` 移入消费任务的实例句柄调用 `sleep`，请求方先超时。随后发送一个排在慢请求后面的请求，确认迟到回复路径实际执行。
- factory、start、消息循环和 stop 的线程及 Context 保持一致，循环可使用 `Rc<Cell>`。

广播是尽力投递。本例每订阅者默认容量为 256，仅发送三条消息；不代表满队列时也可靠投递。
超时不会撤回已入队消息，迟到回复的 `ReplyClosed` 由服务显式处理。

## pipeline：配置、多实例与背压

```text
有限源 1..=5 ── pipe_to ──→ Hasher × 2 ── send ──→ Worker Sink
                            共享 HashConfig        Stream.take(5)
                                   │
                       ordered / unordered blocking
                                   │
                            固定两个 OS Worker
```

- 使用 `DeploymentOptions::config` 共享强类型 salt 配置，一次部署两个 Hasher。全部结果到达后，用 `DeploymentGroup::stop()` 结束两者。
- 每个消息队列容量为 1，Sink 接收慢时，等待沿流水线传回数据源。
- 同一个 seed 分别通过 `execute_blocking` 和 `execute_blocking_unordered` 计算校验和，并核对结果。
- Sink 用 `take(5)` 定义结束条件。收集结果按 seed 排序，再在调用方复算校验。
- 打印运行与关闭快照，展示流水线的活跃计数和队列状态。

预期看到 `deployed 2 hashers with shared salt=0x5a5a`、五组校验和和 `close=closed`。
不同消费者可以并行，因此不承诺处理完成顺序；ordered 只保证同 Context 的 blocking FIFO。
队列快照和满事件计数受实际调度影响，示例不要求每次运行都出现固定等待数量。

## verticle_to_verticle：任务管理与服务组合

```text
main ──→ Caller ── select_ok ──→ Upper / Reject
           │
      managed tasks
       ├─ 丢弃句柄 → 仍然执行
       └─ abort → 析构 → TaskCancelled
```

- 用 channel 放行任务，确认丢弃 `TaskHandle` 后，任务仍由部署管理并继续运行。
- 等待另一任务启动后调用 abort，等待 `TaskCancelled`，并通过析构通知确认用户状态已销毁。
- 单个任务结束或取消后，Caller 继续处理请求，返回 `HELLO`、`VERTX`、`RUST`。
- `try_join_all` 等待全部成功；`join_all` 同时保留 Upper 成功结果和 Reject 的业务失败。
- Caller 使用 `select_ok` 等待第一个成功，显式丢弃剩余请求 Future；服务允许预期的迟到回复。
- 用共享的 `RequestAddress` 声明三个服务的地址和响应类型，调用时由编译器推断返回类型。
- 单独取消 Caller 的消费任务并等待结束，再次请求 Caller 得到 `NoConsumer`。此时 Caller 部署仍能接收任务，最后从外部停止部署。

abort 只能在执行器重新取得执行权后生效，不能抢占同步死循环或中断已开始的 blocking 闭包。
取消时序由 channel 握手控制，没有依赖 sleep 猜测任务是否已经执行。

## bounded_mailbox：确定性观察满队列

```text
容量 1 的 mailbox 已有消息 1
 ├─ try_send(2) → QueueFull
 ├─ send(3) → Pending → 取出 1 → 完成入队
 └─ publish(99) → 满队列丢弃
最终接收 [1, 3]
```

消费者使用外部 pull 模式，不自动取消息。手动 poll send Future 后，检查 `waiting_senders=1`；
满队列时 publish 的返回成功不等于送达，广播丢弃计数增加 1。
取出消息后 send 才能完成。示例不使用 sleep，不依赖调度恰好出现队列满。

## deployment_rollback：失败实例也需要清理

```text
计划创建 3 个实例
  0：注册消费者 → start 成功 → 后续被回滚
  1：注册消费者 → start 失败 → 框架清理
  2：不再创建
```

第二个实例故意返回 `StartFailed`。检查外层 `DeploymentFailed` 的首错与标准 source 链，
确认 rollback 错误列表为空、只创建了两个实例、两者 stop 各执行一次、地址路由已注销。
预期看到启动失败 ERROR 日志和 `created=2, stopped=[0, 1], routes removed`，最后退出码为 0。

## nested_deployment 父子部署

应用部署 `Application`。其 `start` 用 `vertx.deploy_worker(...)` 启动 `Lookup` 子部署，子部署通过类型化地址回复 `42`。
应用只停止父部署，父 `stop` 断言子状态已经析构。随后请求同一地址得到 `NoConsumer`。

## external_dispatch 外部派发

```text
外部 OS 线程 ── Vertx::run_on_context ──→ 实例级 EventLoop 任务
             └─ Deployment::spawn ─────→ 指定部署及其 EventLoop
```

外部线程持有一份 `Vertx` 来提交实例级任务，通过 `Deployment` 定向派发，再把结果句柄交给异步调用方等待。`run_on_context` 把实例句柄传入闭包，在 EventLoop 上执行，部署 ID 为 `None`。
定向任务检查 Context ID、部署 ID 和实际 OS 线程，确认与启动时一致。停止部署后再向它派发会得到 `DeploymentTerminated`。
示例用通道暂时留住一次 blocking 操作。调用方在放行 Worker 之前，从 `diagnostics().threads` 读取任务、线程与 `started_at`，输出当前耗时。
主线程在 Tokio runtime 外 join 提交线程，并保留业务、关闭及 join 的错误。

## graceful_shutdown：超时停止等待，不停止清理

```text
实例任务 request_close() → 任务收到取消 → stop → Worker 清理等待 gate
外部 close().await → ShutdownTimeout → 放行 gate → wait_closed().await
```

部署任务和实例级任务就绪后，`run_on_context` 启动的任务用 `vertx.request_close()` 发出关闭请求。
`stop` 中的 blocking 闭包通过 channel 等待放行，外部调用 `close()` 得到 `ShutdownTimeout`。
等到协作任务退出且 blocking 已启动后，确认实例拒绝新业务。
随后放行 gate，确认清理结果为 42、`stop` 执行一次，并用 `wait_closed()` 确认全部执行器线程退出。

gate 的发送端在失败或业务超时时被丢弃，也能解除 Worker 的等待，不留下永久阻塞的清理操作。
这只是示例控制的可释放操作；框架不能强制中断任意 blocking 闭包。

## deferred_reply：显式移动响应能力

```text
三个请求 → request.into_parts() → 每请求一个受管任务
                                → blocking 计算
                                → TypedReplyHandle.reply_with() → 请求方
```

消费循环拆出消息体、headers 和 `TypedReplyHandle`，校验 `correlation-id`，再把工作交给 `spawn_local` 任务。
任务通过共享 Worker 池计算校验和，返回大写文本和校验和。
使用 `request_message_with` 的调用方检查响应体和相同的关联 header；预期看到 `job-0` 至 `job-2` 的结果，输出顺序不固定。

循环逐条接收，并把三个请求的工作分别交给受管任务，因此它们可以并发完成。应用显式设置响应 headers。

## eventbus_codec 字节编解码

调用方把 `u32` 编码成四字节大端序的 `Vec<u8>`。消费循环解码后将数值翻倍，再编码回复。示例验证 21 的回复解码为 42，三字节的请求返回 `RecipientFailure`。应用负责编解码，EventBus 校验消息体类型并负责投递。

## error_handling 业务拒绝与异常

```text
业务拒绝              → 请求方收到 RecipientFailure
第一次消息 Err        → 订阅回调
清除订阅回调后 Err    → 部署回调
清除部署回调后 panic  → 实例回调
随后正常请求          → 请求方收到 healthy
```

示例通过 `processing().run(...)` 隔离单条消息。发生 `Err` 或 panic 且回复句柄随消息释放时，请求方得到 `ReplyClosed`。
最后用正常请求验证消费者继续工作，每次异常只通知一个回调。
演示 panic 时默认 Rust panic hook 会打印 `expected message processing panic`，程序仍以退出码 0 结束。

## tcp_shared_listener：手动接收 TCP 连接

第一个普通 Verticle 绑定 `127.0.0.1:0`，第二个用返回的实际地址加入。两个 Verticle 各用一个 `spawn_local`
任务接收一条连接并回显一个字节。示例内置客户端，向同一端口发送 `41` 和 `42`，并核对回显。
预期输出同一个本地地址和两个不同的 `EventLoopId`，端口及处理顺序由实际调度决定。

## tcp_framed_request TCP 分帧与类型化请求

```text
TCP 字节 → 长度前缀分帧 → 解码 u32 → RequestAddress<u32, u32> → 编码回复
```

示例限制帧体为 4 字节，帧头使用大端 `u32` 长度。客户端跨两次写入发送第一帧的长度前缀，并将余下字节和第二帧一起发送，验证 `21` 和 `7` 得到 `42` 和 `14`。
随示例提供的内存流测试验证未完成的帧会等待、多个帧逐条产出，以及超长帧在读取消息体前失败。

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

消费状态可由单个任务持有。需要在同一 EventLoop 的多个任务间共享时，简单值可用 `Rc<Cell<_>>`，复合值可用 `Rc<RefCell<_>>`，在 `.await` 前结束 `RefCell` 借用。跨部署可用 EventBus 协调。

## 相关主题

[生命周期与关闭](lifecycle.md)、[EventBus](eventbus.md)、[背压传输](streams.md)、[原生 Worker 调度与 Future 组合](worker-and-futures.md)。
