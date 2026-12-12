# 错误与可观测性

[返回文档索引](index.md)

```text
用户 Future / blocking / 消息
       ├─ tracing Span + Dispatch：每次 poll / drop 恢复，不跨 await 持有 guard
       └─ Diagnostics：计数 + 当前线程操作 + 可选的有界任务详情
                            ↑
                  Vertx::diagnostics() 外部直接读取
```

| 入口 / 数据 | 保证 |
|---|---|
| `ExecutionInfo::context_id` / `TaskHandle::id()` | 进程内唯一；任务句柄与对应诊断记录使用相同 TaskId |
| `VertxRuntimeBuilder::diagnostics(DiagnosticsOptions)` | 默认启用轻量计数及线程当前操作；`enabled=false` 关闭诊断记录 |
| `task_details` / `max_task_details` | 详情默认关闭；开启后默认最多 1024 个活跃记录，截断有标记；不保留历史 |
| `queue_details` / `max_queue_details` | 队列详情默认关闭；开启后快照默认最多 1024 条，queue_details_truncated 标记截断 |
| `Vertx::diagnostics()` | 同步采样，不向目标 EventLoop 发命令，不获取 Context 执行锁；不是全局事务快照 |
| 活跃计数 | 部署、任务、就绪任务、路由消费者、blocking 等待/运行；任务包含生命周期驱动及 blocking |
| 累计计数 | 任务成功/失败/取消、请求超时、广播丢弃、队列满事件；用户状态析构后才完成任务记录 |
| `in_flight_messages` | 受管 Handler 已启动、尚未结束的处理数，手动接收后由业务自行统计 |
| `late_replies` / `automatic_reply_failures` | 回复时请求方已离开的总次数，后者只统计其中自动回复的次数 |
| `dropped_message_traces` | 因缓冲区争用、通道满或读端丢弃而损失的观测条数。一条业务消息可能对应多条观测 |
| `rejected_try_sends` | 立即发送的所有拒绝次数，包括邮箱满、无订阅、类型冲突和关闭 |
| 队列摘要 | queued_messages 为已入队元素，reserved_slots 为已获许可，waiting_senders 为等待准入的发送者；详情含地址、消费者/Context/部署 ID 及容量 |
| 线程当前操作 | OS ThreadId、ContextId、TaskId、物理 EventLoopId、开始时间及 `ThreadOperation::{FuturePoll, FutureDrop, Blocking}` |
| 清理进度 | `DeploymentSnapshot.stage` 使用 `DeploymentStage`，同时提供 `parent_id`。`DiagnosticsSnapshot.close_stage` 使用 `CloseStage`，如 `Draining`、`WorkerJoin`、`Closed`、`Failed` |

用枚举筛选快照，用 `as_str()` 或 `Display` 输出日志用的名称。关闭诊断时，`close_stage` 是 `CloseStage::Disabled`。用 `closed().await` 等待确切的关闭结果和线程回收。部署进入 `Stopped` 后移除记录。

实例级任务的 `TaskSnapshot::deployment_id` 为 `None`。诊断只保存 ID、时间和小型元数据，不强持有 Context、Verticle 或用户 Future。
任务销毁时删除详情；晚到的 wake 不复活记录。未采集的任务不会为了补齐列表而被保留。
受管 Handler 通过 `message_id` 关联处理耗时。手动接收用 `recv_traced` 和 `MessageContext::instrument` 显式传播追踪。
消费者数量指有效路由订阅。作用域清扫、实例关闭和消费任务结束都按订阅 ID 注销。
收发计数分别写入不同的缓存行，快照采样两者之差并限制在邮箱容量内。Handler 在途数和满队列等计数用原子变量采样。耗时换算、队列详情复制和排序在锁外完成。
裸 Tokio 任务、用户自建线程及等待 Worker 执行门的时间不在监控范围内。

| 耗时字段 | 起止 |
|---|---|
| `MessageStage::Enqueued` | 从开始计时到准备提交。单发和请求包含等待邮箱空位的时间 |
| `MessageStage::Dequeued` | 从标记入队到取出 |
| `MessageStage::Processed` | 受管 Handler 的回调、异步等待和清理用时 |
| `ready_queue_wait` | 任务提交/从等待变为就绪，到进入下一次 poll；不包含 Future Pending 等待 |
| `ordered_wait` | blocking 等待同 Context 有序锁 |
| `worker_queue_wait` | blocking 提交到固定 Worker 池，到 Worker 取出 |
| `synchronous_elapsed` | 单次同步 poll/drop 或 blocking 执行 |
| `total_elapsed` | 任务提交到用户状态析构，包含异步等待；不能当成线程阻塞时间 |

EventLoop poll/drop 的慢操作阈值默认 100ms，Worker poll/drop 与 blocking 默认 1s。达到阈值的同步操作在返回时记录完整耗时。
应用可用 `DiagnosticsOptions::blocked_thread_check_interval` 开启进行中告警。

```rust
use std::time::Duration;
use vertx_rs::{DiagnosticsOptions, VertxRuntime};

let builder = VertxRuntime::builder().diagnostics(DiagnosticsOptions {
    blocked_thread_check_interval: Some(Duration::from_millis(250)),
    ..Default::default()
});
```

该配置默认 `None`。诊断开启且间隔为正数时，实例在独立线程定期检查活跃的同步操作。每次操作达到阈值后最多发一条进行中告警，沿用 `build()` 时的 tracing Dispatch。扫描间隔决定采样频率，耗时阈值决定是否告警。Future 返回 `Pending` 后释放活跃记录，下次 poll 单独计时。关闭实例会等待检查线程退出。

应用也可直接读 `diagnostics().threads`，根据任务 ID、Context、实际线程和 `started_at` 查看当前执行情况。 [外部采样示例](examples.md#external_dispatch-外部派发)

结构化日志关联实例、部署、Context、任务、EventLoop、OS 线程以及 message_id/request_id/address；
错误提供稳定的 `VertxError::kind()`。框架在调用 EventBus 回调及其 Future 的每次 poll 和 drop 时恢复消息 Span，跨线程保留发送方 Dispatch。
消息 Span 保留发送方的因果父链；`message_handler` 子 Span 单独标明接收方 Context/Task，不能把父链当作当前 Context。
不输出消息体或全部 headers，库不安装 subscriber。示例支持 `RUST_LOG` 和 `LOG_FORMAT=json`。
默认摘要采集仍会在每次 poll 更新状态，并包装 Waker 跟踪就绪；轻量不等于零开销，可用 enabled=false 关闭采集。
队列摘要只统计当前已注册队列，注销即移除，累计满事件保留到实例结束。
满事件在非阻塞准入返回 Full，或一次异步准入首次等待且观察到容量耗尽时计数；重复 poll 不重复计数，Tokio 的协作让出本身不算队列满。
诊断注册表每个活跃队列保存一条弱引用及计数元数据，不强持有消息、sender、receiver 或 Context；详情上限限制快照输出。
容量按消息数量计算，待发送 Future、单条消息大小及任务数量均没有全局上限，不能据此宣称整个进程内存有界。
日志细节主要在 debug/trace；开启这些级别会增加开销，不承诺未经测量的性能提升。

## 事件总线观测

```text
默认诊断计数                                → vx.diagnostics()
发送方 Span / Dispatch                     → Handler 或 recv_traced
可选的投递、接收、处理和回复记录 → 8 个分片 → 有界批次 → 应用 Tokio 任务
```

| `eventbus::MessageTracing` | 行为 |
|---|---|
| `Off` | 默认。跳过逐条计时和观测通道 |
| `Sampled { every }` | 每个实例从第一次采样判定起，每隔 `every` 次选一次。请求和对应回复共用一次判定 |
| `Full` | 每次投递都尝试记录，仍可能丢失观测 |

通过 `VertxRuntime::builder().message_tracing(...)` 开启。应用调用一次 `runtime.take_message_traces()`，关闭采集或重复取用时返回 `None`。在启用时间驱动的应用 Tokio 运行时中调用 `reader.recv().await`。见[完整示例](../examples/message_traces.rs)，示例每 1024 次选一次。

- 每个分片积满 64 条提交一批，通道最多容纳 64 批。读者持续轮询时每 100 ms 尝试提交零散记录，实际时间受运行时调度影响。框架不另开导出线程。格式化、聚合及网络写入由应用负责。
- 分片争用、通道满或读端关闭时丢弃观测，投递结果不受影响。丢弃读端会丢弃尚未读取的批次。默认诊断会记录损失，关闭诊断时快照里的计数仍为零。
- 每次投递使用独立的 `message_id`，通过它关联 `MessageObservation`。跨分片的记录可能乱序或缺失，记录里没有正文和 headers。手动接收只测到取出，业务自行统计后续耗时。`MessageStage::Reply` 区分发出、业务失败、请求方离开和收到回复。
- 关闭实例时尝试提交余量，不等待应用导出。应用可以在 `close().await` 后读到 `None` 再结束导出任务。等待导出任务结束前要先发起实例关闭。
- 采样独立于业务日志。安装 `tracing` subscriber 后，框架仍需捕获发送方 Dispatch、建立消息 span 并在处理期间恢复。subscriber 自己的同步逻辑仍会占用调用线程。

## 异常路由

| 失败位置 | API 使用者如何看到失败 | 异常回调优先级 |
|---|---|---|
| 在错误的执行环境启动订阅处理器、本地任务或本地 TCP 入口 | 返回 `ContextMismatch`，`kind()` 为 `context_mismatch` | 由调用方处理 |
| `send`、`request`、原始 `accept`、TCP 服务启动 | 操作直接返回 `Result` | 应用把错误交给受管任务后，由该任务报告 |
| `execute_blocking` | 等待得到一层 `Result`，含闭包返回的业务错误及 `VertxError::Panic` | 由等待方决定是否把错误交给受管任务 |
| `run_on_context` 提交被拒绝 | 目标已关闭准入时跳过并记 debug，目标仍开放时记 error | 提交侧日志 |
| `run_on_context` 回调 panic | 在目标 Context 上报 `VertxError::Panic` | 部署 → 实例 |
| EventBus `handler` / `handler_local` | 报告该条消息的错误，消费循环继续 | 订阅 → 部署 → 实例 |
| 受管 TCP 连接任务 | 当前连接结束，服务继续接收 | 服务 → 部署 → 实例 |
| 受管 TCP 接收循环遇到终止错误 | `TcpServer::closed()` 返回错误 | 服务 → 部署 → 实例 |
| TCP 服务排空期限到期 | `TcpServer::shutdown()` 和 `closed()` 通过 `TcpDrainTimeout` 报告同一个清理结果 | 从关闭结果读取 |
| 受管任务、Verticle 生命周期 | `TaskHandle` 或部署操作返回相应结果 | 部署 → 实例 |
| 关闭时 Worker / EventLoop join | `VertxRuntime::closed()` 通过 `CleanupFailed` 保留错误 | 从关闭结果读取 |

每次报告只调用优先级最高的已配置回调。注册订阅前用 `set_exception_handler` 配置订阅，用 `TcpServerOptions::with_exception_handler` 配置服务。用 `Deployment::set_exception_handler` 覆盖本部署，用 `VertxRuntime::set_exception_handler` 设置实例回退。

- EventLoop 和 Worker 都按当前逻辑 Context 查找回调。回调同步执行，可用 `ExecutionInfo::current()` 查看所属部署和物理线程。单个 EventLoop 的回调执行期间同线程的任务也在等待。
- 实例和部署的回调允许跨线程设置和清除。框架在锁外调用或释放回调。封存后，部署更新返回 `DeploymentTerminated`，实例更新返回 `VertxClosed`。
- `panic=unwind` 时，框架在用户 Future、生命周期、blocking 闭包和异常回调边界捕获 panic，恢复 Context 后继续清理。回调自身的 panic 单独记日志。`panic=abort` 会终止进程。
- 框架隔离部署、任务和关闭阶段日志事件的可展开 panic。自定义 tracing 订阅器仍需保证 span 创建、进入和退出等钩子安全。
- 执行器取消当前任务、所属部署停止或实例关闭产生的预期取消直接交给任务结果。业务返回的子任务 `TaskCancelled` 按普通错误上报。析构在此期间触发的 panic 仍会上报。读取别的部署的流时遇到终止会按任务错误处理。
- 诊断启用时，框架为每次失败发出一条错误事件。等待 `TaskHandle` 可以同时读取同一个错误。EventBus 的单条处理错误由异常回调观察。消费任务的终止错误可从 `Subscription::closed()` 读取，周期任务通过 `TaskHandle` 返回错误。

| 错误 | 用途 |
|---|---|
| 原始错误 | 只有一个失败时保持原类型 |
| `LifecycleFailed { cause, cleanup }` | 保留主错误及后续清理失败，包括 start/stop 和 pipe close，不覆盖首错 |
| `DeploymentFailed { cause, rollback }` | 仅用于多实例部署失败后的回滚 |
| `DeploymentCleanupFailed { deployment_id, cause }` | 组停止或回滚汇总错误时标出失败成员，并保留原始错误 |
| `CleanupFailed` | 多成员组汇总成员清理错误。实例关闭汇总排空、根部署清理和 Worker/EventLoop join 错误 |

带 `cause` 的错误可用标准 `Error::source` 继续查看原始错误。Worker join 失败也由实例关闭结果报告。
任务取消、业务失败、类型错误、请求超时、panic、关闭超时仍保持各自的结构化错误类型。

## 相关主题

[生命周期与关闭](lifecycle.md)、[验收与测试组织](testing.md)。
