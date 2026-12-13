# 示例与共享状态

[返回文档索引](index.md) · [新手学习路径](getting-started.md)

## 选择示例

[示例目录](../examples/README.md)按基础、执行模型、消息通信、生命周期与错误、网络、综合实践列出全部示例，附运行命令和预期结果。下面解释几个容易看错的执行顺序。

- **单文件示例**直接展示 `VertxRuntime::try_new()` 或 `builder().build()` 和 `runtime.run(...)`。`run` 等待普通关闭，业务和关闭都失败时返回 `LifecycleFailed`。
- **使用 [support](../examples/support/mod.rs) 的核心示例**把日志写入交给后台线程。`run_and_close` 在 `runtime.run` 内给业务阶段设置 5 秒超时，成功关闭后检查部署、任务、消费者、队列和 blocking 计数归零。
- **显式关闭**见 [graceful_shutdown](../examples/graceful_shutdown.rs)。需要对指定 TCP 服务排空时，见 [axum_http1](../adapters/axum/examples/axum_http1.rs)。

### 线程与 Context

```text
event_loop_affinity   A 在线程 1 等待 Tokio sleep → A 在线程 1 恢复
context_handle        应用线程提交任务 → 原部署的 Context 执行 → 部署停止后拒绝提交
context_isolation     A 在线程 1 等待 B → B 在线程 1 执行 → A 在线程 1 恢复
spawn_blocking        A 在 EventLoop 提交工作 → Worker 执行 → A 在原 EventLoop 恢复
```

[线程亲和性](../examples/event_loop_affinity.rs)先打印启动时的 CPU 绑定状态，再检查实际 OS 线程和 Context。[隔离示例](../examples/context_isolation.rs)只启动一条 EventLoop 线程，用两次 `vertx.new_context()?` 创建两个不同的 Context。[同步工作](../examples/spawn_blocking.rs)用 `ExecutionInfo::executor_thread` 识别执行位置，blocking 闭包仍可读取原 Context 的 ID。

[跨线程回派](../examples/context_handle.rs)在部署启动时用 `ctx.handle()` 获取句柄，通过 `oneshot` 交给应用线程。应用线程用 `context_handle.spawn(...)?` 提交任务，检查任务的 Context ID 和线程 ID 与原部署一致。部署停止后，`context_handle.is_stopping()` 返回 `true`，再次提交得到 `DeploymentUnavailable`。

[Worker 初始化](../examples/worker.rs)用 `deployer().start_worker` 取得拥有所有权的 `WorkerContext`。等待后可能换线程，逻辑 Context 仍保持不变。

[部署管理](../examples/deployment_management.rs)按 ID 顺序打印 `catalog` 和 `worker_initializer`，再按 ID 停止父部署，验证列表为空。

### TCP 与 HTTP 示例

用 `serve_tcp` 启动普通 TCP 服务。库负责接收连接、限制并发和关闭服务，应用只写每条连接的处理逻辑。

```rust
use tokio::io::AsyncWriteExt;
use vertx_rs::net::TcpConnection;

let server = vertx
    .serve_tcp(
        ([127, 0, 0, 1], 0).into(),
        async |mut connection: TcpConnection<'_>| {
            connection.write_all(b"hello\n").await?;
            Ok(())
        },
    )
    .await?;
```

端口 `0` 由系统分配，用 `server.local_addr()` 取得实际地址。处理器写完一行后返回，库关闭这条连接。`server.close(grace).await` 停止服务并等待连接清理。

| 示例 | 场景 | 重点 API |
|---|---|---|
| [tcp_echo](../examples/tcp_echo.rs) | 内置客户端验证四字节回显 | `serve_tcp`、`close` |
| [tcp_framed_request](../adapters/codec/examples/tcp_framed_request.rs) | 在一条受管连接里按应用协议读写多帧 | `serve_tcp`、`LengthDelimitedCodec`、`TcpServer::close` |
| [tcp_shared_listener](../examples/tcp_shared_listener.rs) | 两个部署共享端口，各自决定何时领取一条连接 | `listen_tcp`、`accept`、`spawn` |
| [axum_http1](../adapters/axum/examples/axum_http1.rs) | 两个服务共用一个 HTTP/1.1 端口并显式排空 | `ConnectInfo`、`VertxRuntime::close_with_drain` |

## 运行方式

在仓库根目录运行 `cargo run --example <示例名>`。使用 `support::init_tracing` 的核心示例可以指定日志级别与格式。

```sh
cargo run --example ping_pong
RUST_LOG=vertx_rs=debug cargo run --example pipeline
RUST_LOG=vertx_rs=debug LOG_FORMAT=json cargo run --example pipeline
```

`LOG_FORMAT=json` 控制 tracing 日志格式。示例在应用侧打印业务结果，并用断言检查执行行为。

## ping_pong：一次请求和回复

```text
应用 ── request(&PING, ()) ──→ event_bus.respond ── "pong" ──→ 应用
```

[ping_pong](../examples/ping_pong.rs) 从 `vertx.event_bus()` 取得总线，在 `deployer().start` 闭包中用 `event_bus.respond(&PING, ...)` 注册并启动消费任务。部署完成后应用用 `vertx.event_bus().request` 发起请求，输出 `ping -> pong`，再等待部署停止和实例关闭。

## verticle_to_verticle：两个部署之间的请求

```text
应用 ── greet ──→ Greeter ── uppercase ──→ Uppercase
应用 ←── Hello, VERTX! ─────┘ ←── VERTX ──────────┘
```

先部署 `Uppercase`，再部署 `Greeter`。它们共享一个 EventLoop，各有自己的 Context。`Greeter` 先去掉姓名两端的空白，再把大写结果拼成问候语。`Greeter` 的处理器等待大写请求的回复时，`Uppercase` 可以运行。输出 `Hello, VERTX!`。

## task_lifecycle：分离任务与注销订阅

向 `counter.detach_task` 发请求。同步 handler 用 `spawn` 提交子任务后立即丢弃 `JoinHandle`，由同一 EventLoop 上的子任务回包，确认它仍能执行。向 `COUNT` 发两次请求，得到计数 `1` 和 `2`。再请求 `counter.unregister_count`，等它注销 `COUNT` 订阅并回复。此时请求 `COUNT` 得到 `NoConsumer`，请求 `HEALTH` 仍得到 `ready`。最后用 `deployment.stop().await` 停止该部署。

## 常驻服务与分组限额

- [supervisor](../examples/supervisor.rs) 在启动阶段登记关键任务，邮箱可用后确认就绪。循环按节拍处理消息，应用同时等待回复和服务退出。
- [service_group](../examples/service_group.rs) 用 `FuturesUnordered` 一起轮询两个服务。调度器先完成部署，再收到初始化消息。另一个服务仍卡在启动时，应用就能取得调度器的退出原因，按 ID 停止它。
- [admission_limits](../examples/admission_limits.rs) 用两个 Tokio 信号量分别限制文件和控制作业。丢弃等待句柄后，文件组仍会拒绝新工作，控制作业可继续。停止时取消等待许可。

## timers：定时广播

Verticle 在 `start` 中注册 `HEARTBEAT` 的两个订阅。受管任务用 `interval_at` 延迟首轮、跳过错过的节拍，每次触发各广播一条消息。应用分别向 `heartbeat.monitor` 和 `heartbeat.audit` 发请求，等两个订阅各自攒齐 `[1, 2, 3]` 并回包，确认广播任务正常结束。 [定时器](timers-and-config.md)

## 请求和消息流

| 示例 | 执行顺序 |
|---|---|
| [取消请求](../examples/request_cancellation.rs) | 等处理器确认启动后丢弃请求 Future，处理器通过 `reply.closed().await` 观察取消 |
| [消息流](../examples/message_stream.rs) | 在订阅所属 Context 用 `take(3)` 和 `try_fold` 求和 |
| [计数器](../examples/counter.rs) | 用同一个 `Requester` 依次提交两次累加和一次读取 |

## request_timeout：超时和迟到回复

[request_timeout](../examples/request_timeout.rs) 使用默认串行的请求处理器。第一条请求进入处理器后通过 `oneshot` 通知应用，再等待放行。此时应用用 `request_with_options` 发第二条请求，等到 `RequestTimeout` 后放行第一条。第二条请求仍然会执行，处理器通过另一个 `oneshot` 传回迟到回复的结果 `ReplyClosed`。

## pipeline：配置、多实例与背压

```text
有限源 1..=5 ── send().await ──→ Hasher × 2 ── send().await ──→ Worker Collector
                                  使用同一个 salt               handler 收集 5 条
                                         │
                                  spawn_blocking
```

- `deployer().deploy_many(2, move |_| Hasher { salt })` 用同一个 salt 创建两个 Hasher。全部结果到达后，用 `DeploymentGroup::stop()` 结束两者。
- 从 Collector、Hasher 到 Source 依次部署，确保下游已注册。用 `MessageAddress` 在各阶段共用消息类型。
- 每个消息队列容量为 1，Hasher 的在途上限也为 1。Collector 接收慢时，Hasher 的 `send().await` 等结果邮箱空位。Hasher 的邮箱也可能随之填满，Source 就在发送循环里等当前消息入队。
- Hasher 用 `consumer(...)?` 设置邮箱容量，再用 `register` 注册异步处理器，在 EventLoop 消费消息，把同步校验和计算交给 `spawn_blocking`。Collector 在 Worker Verticle 的 `start` 里用 `register` 注册同步回调。
- 应用请求 `results.collect`。Collector 攒齐五条结果后回包，应用按 seed 排序并复算校验。

预期看到 `deployed 2 hashers with shared salt=0x5a5a`、五组校验和和 `close=closed`。
两个 Hasher 可以并行，结果到达顺序可能和输入顺序不同。每个消费者默认串行，blocking 工作由共享 Worker 池处理。
要稳定观察队列满和等待发送的过程，运行 [bounded_mailbox](#bounded_mailbox确定性观察满队列)。Future 组合器见 [Worker 与 Future 组合](worker-and-futures.md)。

## bounded_mailbox：确定性观察满队列

```text
消费者暂停读取，容量为 1 的邮箱里已有消息 1
 ├─ publish(99) → 跳过满邮箱，dropped=1
 └─ send(2) → 等待空位 → 恢复读取并取出 1 → 2 入队
最终收到 [1, 2]
```

[bounded_mailbox](../examples/bounded_mailbox.rs) 用 `event_bus.subscribe_with_capacity(&MAILBOX, 1)` 注册邮箱。发送方先 `reserve` 预留空位，检查 `reserved_slots=1` 后提交消息 1。受管任务等 `oneshot` 放行后再读取。`try_join!(biased; ...)` 先推进消息 2 的发送，再检查 `waiting_senders=1`，最后放行消费者。应用等待消费任务返回，核对实际顺序。

## deployment_rollback：失败实例也需要清理

```text
计划创建 3 个实例
  0：注册消费者 → start 成功 → 回滚时 stop 报错
  1：注册消费者 → start 失败 → 框架清理
  2：不再创建
```

`deployer().deploy_many` 把从 0 开始的序号传给构造闭包。第二个实例故意返回 `DeploymentStartFailed`，第一个实例在回滚的 `stop` 中报错。检查 `BatchDeploymentFailed` 的首错和回滚列表，用 `DeploymentCleanupFailed.deployment_id` 定位第一个实例。
示例确认只创建了两个实例、两者 `stop` 各执行一次、地址路由已注销。预期看到错误日志和回滚成员的 ID，最后退出码为 0。

## nested_deployment 父子部署

应用创建根部署 `Application`。其 `start` 用 `ctx.deploy_worker(...)` 启动直接子部署 `Lookup`，由 `Lookup` 通过类型化地址回复 `42`。
停止 `Application` 会等待 `Lookup` 清理完成。随后请求同一地址得到 `NoConsumer`。 [父子部署规则](lifecycle.md#父子部署)

## external_dispatch 外部派发

```text
外部 OS 线程 ── context_handle.spawn × 2 ─→ 复用同一实例级 Context 和 EventLoop
             └─ EventBus::request ─→ Verticle 在所属 Context 处理请求
```

[external_dispatch](../examples/external_dispatch.rs) 保存 `vertx.new_context()?`，派发两次任务，从两个句柄取回 Context ID 和线程 ID。`service.inspect` 的回复来自另一个部署，处理器核对执行位置与启动时一致。部署停止后，请求该地址得到 `NoConsumer`。

应用向 `service.blocking` 发请求。Worker 进入闭包后通过 `oneshot` 通知应用采样。应用从 `diagnostics_snapshot().active_thread_operations` 读取任务、线程与运行时长，再放行 Worker。

## graceful_shutdown：超时停止等待，不停止清理

```text
业务任务 → oneshot 通知应用 → runtime.begin_close() → 任务收到停止信号 → stop → Worker 等待放行
外部 timeout(..., runtime.wait_closed()) → 等待超时 → 放行清理 → runtime.wait_closed().await
```

[graceful_shutdown](../examples/graceful_shutdown.rs) 的业务任务通过 `oneshot` 通知应用发起关闭，收到部署停止信号后退出。应用调用 `runtime.begin_close()?`，等待任务发出退出通知和 Worker 发出开始清理的通知。

用 `timeout` 限制第一次 `runtime.wait_closed()` 的等待时间。超时后确认实例拒绝新业务，再放行 Worker，第二次等待 `wait_closed()` 完成。示例还检查清理结果为 42，`stop` 只执行一次。应用提前退出时丢弃发送端也会解除示例里的等待。框架无法强制中断任意同步代码。

## deferred_reply：定时延迟回复

```text
一条请求 → on_request 回调拆出回复句柄 → 异步等待 100 ms → reply_sender.send_with_options(...)
```

回调从 `Request` 拆出正文、headers 和 `ReplySender`，用 `ContextHandle::try_current()?` 获取原 Context。等待 100 ms 期间，若 `reply_sender.closed()` 完成或部署停止，就提前退出。等待时让出线程，时间到后在同一个 EventLoop 线程恢复，把正文转成大写，再带关联 header 回复。
调用方用 `event_bus.request_full_with_options` 得到 `Response`，检查回复正文和关联 header。预期输出 `job-0: ALPHA`。

## eventbus_bytes 传输字节

两端共享 `RequestAddress<Vec<u8>, Vec<u8>>`，`ByteRequestAdapter::new(...)` 为两端选择字节直通 codec。消费任务内解析四字节大端格式。示例验证 21 的回复解码为 42，三字节的请求返回 `RequestRejected`。在 TCP 边界编解码并直接投递业务类型的写法见 [tcp_framed_request](#tcp_framed_request-tcp-分帧与类型化请求)。

## eventbus_codec 批量商品报价

适配器通过 `ByteRequestAdapter::with_codecs(...)` 绑定报价协议。请求 codec 校验版本、条目数和长度，并解码为 `QuoteRequest`。`on_request` 注册的处理器调用 `QuoteService` 按商品编号和数量计算报价并显式回复，再由适配器编码总件数和总价。示例验证 5 件商品共 3948 分，错误版本和截断请求在应用边界被拒绝，未知商品和零数量由目录返回业务错误。

## error_handling 业务结果与异常回调

[error_handling](../examples/error_handling.rs) 在实例上设置默认回调，部署用 `ctx.set_exception_handler` 覆盖。任务返回业务错误时，等待者直接拿到错误。消息处理器拒绝读数 0 并丢弃回复句柄时，Context 回调同步计数一次。下一条请求仍能收到 42。

[exception_handler](../examples/exception_handler.rs) 演示两次受管任务 panic。第一次触发 Context 回调，清除后第二次触发实例回调。两次等待均得到 `JoinError::Panic`，随后仍可运行下一项任务。应用自建的通道只用于记录回调顺序。见[异常路由](diagnostics.md#异常路由)。

## tcp_framed_request TCP 分帧与类型化请求

```text
TCP 字节 → 长度前缀分帧 → 解码 u32 → RequestAddress<u32, u32> → 编码回复
```

`serve_tcp` 为每条连接调用一次处理器。处理器用 `Framed` 在连接内循环读帧，每帧发一次 EventBus 请求。帧体为 4 字节，帧头使用大端 `u32` 长度。客户端拆分第一帧的长度前缀，并将余下字节和第二帧一起发送，验证 `21` 和 `7` 得到 `42` 和 `14`。
客户端退出后用 `server.close(grace).await` 等到套接字和监听登记清理完成。

## tcp_shared_listener：手动接收 TCP 连接

第一个部署绑定 `127.0.0.1:0`，通过 `oneshot` 把实际地址和任务句柄传给应用。应用用同一个地址启动第二个部署。两个部署各用一个 `spawn`
任务接收一条连接并回显一个字节。示例内置客户端，向同一端口发送 `41` 和 `42`，并核对回显。
预期输出同一个本地地址和两个不同的 `EventLoopId`，端口及处理顺序由实际调度决定。

## axum_http1：在受管任务中运行 Axum Router

应用用 `serve_axum_with_options` 启动第一个实例级服务。Verticle 在 `start` 中调用 `serve_axum_local_with_options` 加入同一地址。内置客户端发起 HTTP/1.1 请求。
路由读取 `ConnectInfo<SocketAddr>` 获取对端地址，检查 yield 前后的 EventLoop，并用 EventLoop ID 作为响应。
预期看到同一个地址分别返回两个不同的 `EventLoopId`。示例把两个 `TcpServer` 一起交给 `VertxRuntime::close_with_drain(...).await`，等待服务排空、实例清理和线程退出。

应用和 Verticle 可通过 `TcpServerOptions` 设置连接上限。

```rust
let options = TcpServerOptions::default()
    .with_max_connections_per_address(std::num::NonZeroUsize::new(256).unwrap());

let server = vertx_rs_axum::serve_axum_with_options(vertx, addr, router, options).await?;
```

共享地址的服务使用相同的连接上限。连接失败通过所属 Context 或实例默认回调报告。可将 `TcpServer` 交给部署外的任务等待关闭。
[连接限额与线程归属](execution-model.md#受管-tcp-服务) · [关闭顺序](lifecycle.md#关闭实例与服务)

## 共享状态

消息处理器的闭包可以保存计数等消费状态。要和同一 EventLoop 的本地任务共享状态，可在 `_local` 回调中使用 `Rc<Cell<_>>` 或 `Rc<RefCell<_>>`。异步回调里的 `RefCell` 借用应在 `.await` 前结束。跨部署可用 EventBus 协调。 [本地共享状态](../examples/local_state.rs) · [单任务独占计数器](../examples/counter.rs) · [受管任务](lifecycle.md#受管任务)

## 相关主题

[生命周期与关闭](lifecycle.md)、[EventBus](eventbus.md)、[背压传输](streams.md)、[原生 Worker 调度与 Future 组合](worker-and-futures.md)。
