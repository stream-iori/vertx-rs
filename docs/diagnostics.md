# 错误与可观测性

[返回文档索引](index.md)

```text
受管任务（含消费者） / blocking
       ├─ tracing Span + Dispatch：每次 poll / drop 恢复，不跨 await 持有 guard
       └─ Diagnostics：计数 + 当前线程操作 + 可选的有界任务详情
                            ↑
                  Vertx::diagnostics_snapshot() 外部直接读取
```

| 入口 / 数据 | 保证 |
|---|---|
| `ExecutionInfo::context_id` / `TaskHandle::id()` | 进程内唯一；任务句柄与对应诊断记录使用相同 TaskId |
| `runtime::VertxBuilder::diagnostics(DiagnosticsOptions)` | 默认启用轻量计数及线程当前操作；`enabled=false` 关闭诊断记录 |
| `task_spans` | 默认沿用应用已有的 Span。显式开启后，为受管 Future 和 blocking 创建任务 Span |
| `task_details` / `max_task_details` | 详情默认关闭；开启后默认最多 1024 个活跃记录，截断有标记；不保留历史 |
| `queue_details` / `max_queue_details` | 队列详情默认关闭；开启后快照默认最多 1024 条，queue_details_truncated 标记截断 |
| `Vertx::diagnostics_snapshot()` | 同步采样，不向目标 EventLoop 发命令，不获取 Context 执行锁；不是全局事务快照 |
| 活跃计数 | 部署、任务、路由消费者、blocking 等待/运行；任务包含生命周期驱动及 blocking |
| 累计计数 | `completed_tasks`、`failed_tasks`、`cancelled_tasks`、`request_timeouts`、`dropped_broadcast_messages`、`queue_full_events`；用户状态析构后才完成任务记录 |
| `waiting_replies` | 已成功入队、调用方仍在等回复的请求数。收到结果、超时、取消或观察到关闭后减一。等待邮箱空位只计入 `waiting_senders` |
| `active_message_handlers` | 受管 Handler 已启动、尚未结束的处理数，手动接收后由业务自行统计 |
| `late_replies` | 回复或拒绝时请求方已停止等待的次数，即使回调自行处理了错误也会计数 |
| `rejected_try_sends` | 立即发送的所有拒绝次数，包括邮箱满、无订阅、类型冲突和关闭 |
| 队列摘要 | queued_messages 为已入队元素，reserved_slots 为投递时已占用但尚未入队的槽位数，waiting_senders 为等待准入的发送者；详情含地址、消费者/Context/部署 ID 及容量 |
| 线程当前操作 | 采样最外层的同步操作，记录 OS ThreadId、ContextId、TaskId、物理 EventLoopId、开始时间及 `ThreadOperation::{FuturePoll, FutureDrop, Blocking}` |
| `event_loop_affinities` | 按 EventLoop 顺序共享启动时的绑定记录，包含空闲线程，关闭实例后仍可读取。诊断关闭时为空 |
| 清理进度 | `DeploymentSnapshot.stage` 使用 `DeploymentStage`，同时提供 `name` 和 `parent_id`。阶段日志使用 `deployment_name`，构造和命名完成前展示默认名称。查询可停止的部署见[部署管理](lifecycle.md#查询和停止部署)。`DiagnosticsSnapshot.close_stage` 使用 `CloseStage`，如 `Draining`、`WorkerJoin`、`Closed`、`Failed` |

用枚举筛选快照，用 `as_str()` 或 `Display` 输出日志用的名称。关闭诊断时，`close_stage` 是 `CloseStage::Disabled`。用 `wait_closed().await` 等待确切的关闭结果和线程回收。部署进入 `Stopped` 后移除记录。

`EventLoopAffinity` 记录 `event_loop_id`、`thread_id`、目标逻辑 CPU `requested_cpu`、成功绑定的 `bound_cpu` 及 `AffinityStatus`。快照不查询线程此刻正在运行的 CPU。

| `status` | 含义 |
|---|---|
| `Bound` | Linux 接受了绑定请求，两个 CPU 字段相同 |
| `Fallback` | 读取 CPU 集合失败时两个 CPU 字段都为空。单线程绑定失败时仅保留目标 CPU |
| `Disabled` | 策略关闭，保留继承的 CPU 集合 |
| `Unsupported` | 非 Linux 平台显式选择了 `Auto` |

实例级任务的 `TaskSnapshot::deployment_id` 为 `None`。诊断只保存 ID、时间和小型元数据，不强持有 Context、Verticle 或用户 Future。
`TaskSnapshot::elapsed_since_submission` 包括异步等待时间。任务计数按 TaskId 分片，线程当前操作按执行线程分片。快照分别读取这些分片，任务切换状态时各字段可能来自相邻时刻。等待实例成功关闭后，活动计数归零。
默认只在任务提交、结束和 blocking 开始运行时更新任务计数，直接使用执行器提供的 Waker。开启任务详情后，只有登记时拿到详情名额的任务才分配阶段状态、包装 Waker 和记录就绪变化。快照按 TaskId 顺序读取。超过上限的存活任务不会补录，采样时活动数多于详情数就设置 `task_details_truncated`。任务销毁时删除详情，晚到的 wake 不复活记录。
消费者数量指有效路由订阅。作用域清扫、实例关闭和消费任务结束都按订阅 ID 注销。
收发计数分别写入不同的缓存行，快照采样两者之差并限制在邮箱容量内。Handler 在途数和满队列等计数用原子变量采样。队列详情复制和排序在锁外完成。
裸 Tokio 任务、用户自建线程及等待 Worker 执行门的时间不在监控范围内。

### EventBus 积压日志

单个订阅的在途异步回调数首次达到 256 时，框架通过 `tracing` 发出 `WARN`，此后每翻倍再报一次。数量降到 128 以下后，从 256 重新告警。阈值只触发日志，不会暂停消费。应用需要安装能接收该级别的 subscriber。

```text
WARN EventBus handler backlog address=greet context_id=… subscription_id=… in_flight=512
```

`in_flight` 统计已经启动、还没结束的回调。对照快照中的 `queued_messages` 看还有多少消息没出队。单次高并发也会触发日志，判断持续积压时结合 `active_message_handlers` 的变化和请求超时次数。

### 阻塞检测

每个实例默认启动一条独立检查线程，每秒扫描一次。阈值取决于执行操作的物理线程。

| 执行线程 | 同步操作 | 默认告警阈值 |
|---|---|---:|
| EventLoop | Future 的 poll、drop | 2 秒 |
| Worker 和阻塞池 | Worker 的 poll、drop 以及阻塞池的同步闭包 | 60 秒 |

```text
执行线程    写入本线程的任务 ID、操作和开始时间 → 执行用户代码 → 清空活跃标记
检查线程    定期读取记录 → 仍在执行且达到阈值 → 每次操作最多告警一次
```

- 启动时为每条执行线程预留一个[固定位置](../src/diagnostics/thread.rs)。嵌套调用沿用最外层的计时。扫描碰到操作切换时会跳过该样本。
- 检查线程使用 `build()` 时的 tracing Dispatch。操作在下一次扫描前返回可能没有告警，返回时不补打日志。Future 返回 `Pending` 后的异步等待不计入阻塞时间。
- 用 `with_blocked_thread_check_interval(None)` 关闭线程采样和告警，其他计数保留。`with_enabled(false)` 关闭全部诊断采集。实例关闭时等待检查线程退出。

需要更早发现卡顿时，可以缩短扫描间隔和阈值。

```rust
use std::time::Duration;
use vertx_rs::{diagnostics::DiagnosticsOptions, Vertx};

let diagnostics = DiagnosticsOptions::default()
    .with_blocked_thread_check_interval(Some(Duration::from_millis(250)))
    .with_event_loop_threshold(Duration::from_millis(500))
    .with_worker_threshold(Duration::from_secs(10));
let builder = Vertx::builder().diagnostics(diagnostics);
```

应用也可直接读 `diagnostics_snapshot().active_thread_operations`，根据任务 ID、Context、实际线程和 `started_at` 查看当前执行情况。 [线程采样测试](../src/deployment/tests/diagnostics.rs)

结构化日志关联实例、部署、Context、任务、EventLoop 和 OS 线程。请求超时由调用方处理，广播丢弃数见返回的 `PublishReport`。两者只累计计数。错误提供稳定的 `VertxError::kind()`。
不输出消息体或全部 headers，库不安装 subscriber。示例支持 `RUST_LOG` 和 `LOG_FORMAT=json`。
队列摘要只统计当前已注册队列，注销即移除，累计满事件保留到实例结束。
满事件在非阻塞准入返回 Full，或一次异步准入首次等待且观察到容量耗尽时计数；重复 poll 不重复计数，Tokio 的协作让出本身不算队列满。
诊断注册表每个活跃队列保存一条弱引用及计数元数据，不强持有消息、sender、receiver 或 Context；详情上限限制快照输出。
容量按消息数量计算，待发送 Future、单条消息大小及任务数量均没有全局上限，不能据此宣称整个进程内存有界。
DEBUG 记录部署和关闭阶段。任务提交、出队、poll、完成和管道收尾都不逐次打日志。

## EventBus 日志归属

```text
发送任务 A  →  消息体和可选 headers  →  接收任务 B
   日志 A                               回调、轮询和析构使用日志 B
```

每个受管任务在 poll 和 drop 时恢复自己的 Span 和 Dispatch。默认沿用提交时的应用 Span，开启 `DiagnosticsOptions::with_task_spans(true)` 后额外创建 INFO 级的 `context_task` 或 `blocking_task`。EventBus 不把发送方的日志上下文附在消息上，也不为每条消息分配追踪 ID、创建 Span 或记录各阶段耗时。手动收件用 `recv().await`，后续处理沿用读取任务的上下文。

- 查看积压、等待回复、超时或迟到回复时，读取 `vertx.diagnostics_snapshot()`。
- 需要关联上下游时，由应用在请求和回复中显式传递 [`correlation-id`](../examples/deferred_reply.rs)。需要端到端耗时时，在调用方对 `request(...).await` 计时。
- 处理器 panic 仍在出错线程捕获位置和堆栈，异常事件使用接收方的部署、Context 和任务身份。

## 定位异常与选择退出策略

默认使用 Rust 的 `unwind`。框架在受管代码 panic 的那一刻捕获堆栈，等栈展开到隔离边界后再报告。无需设置 `RUST_BACKTRACE`，也不依赖诊断采样。

```text
业务代码 panic
  ├─ 默认       → 保存位置和堆栈 → 隔离本次失败 → 异常回调或日志
  │                                         └→ 任务等待者拿到同一份堆栈
  └─ 应用选 abort → 同步写入 stderr → 终止整个进程
```

| 场景 | 怎么处理 |
|---|---|
| 参数校验、业务拒绝 | 返回普通 `Result` 或调用 `request.fail`。不触发 panic 策略。超时、拒绝和取消不采集堆栈 |
| 意外的应用错误 | 在失败处调用 `VertxError::other("传感器故障")` 或 `VertxError::deployment_start_failed(...)`，记录构造位置和堆栈 |
| I/O 错误 | `?` 转成 `VertxError` 时记录转换位置。`Error::source` 仍可取得原始 I/O 错误 |
| 受管 panic | `VertxError::Panic(failure)` 和 `JoinError::Panic(failure)` 保留 `failure.message` 和共享的 `failure.trace` |
| 聚合错误 | `error.trace()` 沿主因取堆栈。其他清理失败各自保留，按需逐个读取 |

运行 `cargo run --release --example error_handling`。示例中 [read](../examples/error_handling.rs) 返回传感器故障，先看到 `examples/error_handling.rs:行:列`，再看到附近的调用栈。下一条请求仍然成功。

自定义回调可用 `event.error.clone()` 把错误通过 `try_send` 交给日志任务，避免在执行线程上解析符号。日志任务中可以这样读取。

```rust
fn print_failure(error: &vertx_rs::VertxError) {
    if let Some(trace) = error.trace() {
        eprintln!("{} at {}\n{trace}", error.kind(), trace.location);
    }
}
```

- `{trace}` 显示摘录，`trace.backtrace` 保留完整的原生堆栈。跨 `await` 排查时结合任务 ID 和部署。跨消息调用时用应用传递的业务 ID 关联上下游。
- 未设置异常回调时，框架用 `tracing` 记录 `location` 和 `backtrace`。没有 subscriber 时把可用的堆栈写入 stderr。已有 subscriber 时尊重日志过滤。采集、解析符号和写入都有成本，预期中的业务分支用自己的 `Result`。
- 第一次构建实例时，框架串接进程原有的 [panic hook](https://doc.rust-lang.org/std/panic/fn.set_hook.html)。之后安装新 hook 时须继续调用前一个 hook。只有外部线程或 Tokio 任务的 panic 载荷、没有经过本框架 hook 的 `resume_unwind` 等情况，`trace()` 可能为 `None`。框架不会把等待线程的位置当成根因。

### 由应用选择终止进程

如果业务在 panic 后无法安全地继续运行，在应用 `main` 开头、创建线程前调用一次。

```rust
vertx_rs::diagnostics::enable_process_abort_on_panic();
```

这会影响整个进程，包括框架外的线程和原本可被 `catch_unwind` 捕获的 panic。先向 stderr 写入线程、panic 原文、位置和完整堆栈，再调用 [process::abort](https://doc.rust-lang.org/std/process/fn.abort.html)。跳过旧 hook、异常回调、析构和优雅关闭。不要依赖异步日志刷新。终止进程也不会回滚已提交的业务写入。普通 `Err` 不触发退出。

### 保留 Release 行号

仓库已在 [Cargo.toml](../Cargo.toml) 中设置。独立应用需要在自己的工作区根目录设置 [Cargo profile](https://doc.rust-lang.org/cargo/reference/profiles.html)。

```toml
[profile.release]
debug = "line-tables-only"
```

保留与二进制匹配的调试信息和符号文件。优化、内联和符号剥离会影响栈帧的可读性。若应用自行编译为 `panic = "abort"`，框架无法隔离 panic。

## 异常路由

业务结果由调用方处理。框架捕获的异常在出错的线程上同步报告。回调只借用本次事件，不能改变任务结果、替请求方回复或决定重试。

```text
普通任务的业务 Err ───────────────→ TaskHandle 返回 Ok(Err(e))
框架捕获的异常 ─→ 当前 Context 有回调？ ─有→ 调用并返回
                         │无
                  实例有默认回调？ ─────有→ 调用并返回
                         │无
                  tracing::error!
```

| 发生位置 | 调用者看到的结果 | 是否报告给异常回调 |
|---|---|---|
| 任务提交被拒、TCP 绑定失败、发送失败或请求超时 | 对应操作返回 `Err` | 否 |
| 阻塞池已满或名称不存在 | 提交返回 `Overloaded` 或查找返回 `BlockingPoolNotFound` | 否 |
| `spawn` / `spawn_blocking` 返回业务错误 | 等待任务得到 `Ok(Err(e))` | 否，后台任务自行处理 |
| `request.reply(result)` 返回业务结果，或用 `request.fail(...)` 拒绝请求 | 收到业务结果或 `RequestRejected` | 否 |
| 受管任务或 blocking 闭包 panic | `JoinError::Panic` | 是，丢弃句柄也会报告 |
| 部署构造、启动、停止或析构失败 | 启动、停止或关闭返回原始或聚合错误 | 是，独立故障在出错的阶段分别报告，父部署汇总时不重复报告 |
| 消息处理器返回 `Err(VertxError::ReplyClosed)` | 本条处理结束，订阅继续消费 | 否 |
| 消息处理器返回其他非取消错误或 panic | 回复句柄丢弃时请求方收到 `ReplyClosed`，订阅继续消费 | 是 |
| TCP 连接处理失败、接收循环因错误终止 | 单条连接失败不停止服务，终止错误可等 `wait_closed()` | 是 |
| 自身作用域停止引起的正常取消 | 操作结束或返回取消 | 否 |

通过 `Vertx::builder().exception_handler(...)` 配置实例默认回调。在 `EventLoopContext` 或 `WorkerContext` 上用 `ctx.set_exception_handler(...)?` 覆盖，用 `ctx.clear_exception_handler()?` 恢复默认。只能在所属 Context 正常运行时修改。通过 `ctx.handle().spawn` 回派的任务沿用原设置。通过 `vertx.spawn` 创建的新 Context 独立选择回调。见[回调优先级与 panic 隔离测试](../tests/integration/errors.rs)和[主动拒绝与处理器失败](../examples/error_handling.rs)。

- 回调类型为 `Fn(&ExceptionEvent<'_>) + Send + Sync + 'static`。普通 Verticle 在原 EventLoop 上报告，blocking 在执行闭包的阻塞线程上报告。用 `event.execution_info` 读取实际执行位置。`diagnostics::ExceptionEvent` 还包含实例、部署、Context、任务 ID、部署名、来源 `ErrorSource`、阶段 `ErrorPhase` 和原始 `event.error`。多个 blocking 可以同时进入同一回调。
- 回调适合计数、通知或 `try_send`。不要等待 I/O、持锁做慢操作或同步等待本 Context。需要可靠的结果时直接等待 `TaskHandle`、`wait_stopped()` 或 `wait_closed()`。
- 框架释放注册表锁后才调用或释放回调。替换不打断正在执行的旧回调。部署停止和实例关闭会释放相应注册。回调自身 panic 时记录原始异常和回调失败的类别，避免递归调用。Rust 的 panic hook 仍会先运行。
- 未安装回调时，框架发出带有来源、错误类别、实例和 Context 的 `tracing` 错误，关联可用的部署和任务 ID。框架默认日志不输出错误正文。应用日志和进程 panic hook 需要单独脱敏。关闭诊断计数不会关闭这条日志。安装 subscriber 和选择输出方式由应用负责。

### 异步写日志

[综合示例](../examples/support/mod.rs)默认只记录 WARN 和 ERROR。应用用 `tracing_appender::non_blocking` 把写入交给后台线程，保留 `WorkerGuard` 直到 `vertx.close().await` 完成。

```text
EventLoop / Worker    过滤 → 格式化 → 尝试入队 → 继续执行业务
                                      ↓
日志线程                           写入 stderr
```

- 默认队列满时丢弃新日志。把 writer 交给 subscriber 前，用 `let drops = writer.error_counter();` 取得计数器，定期采集 `drops.dropped_lines()`。它只统计入队失败，无法发现后台写入失败。
- 过滤、格式化和入队仍占用调用线程。避免在每次 poll 或收发消息时打印日志。
- 正常退出时 `WorkerGuard` 尝试刷完队列。进程 abort 会跳过析构，`enable_process_abort_on_panic()` 直接向 stderr 打印位置和堆栈。

### Panic 与清理错误

- 消息处理器等待已取消的子任务并返回 `TaskCancelled` 时，仍按这条消息失败处理。
- `VertxError::TcpIo` 保留操作、地址、`ErrorKind` 和原始 `std::io::Error`。可通过 `Error::source` 查看系统错误。

| 错误 | 用途 |
|---|---|
| `LockPoisoned { component }` | 框架内部锁中毒。用 `kind() == "lock_poisoned"` 分类，通过固定组件名定位 |
| 原始错误 | 单次部署失败且没有后续清理错误时保持原类型 |
| `LifecycleFailed { cause, cleanup }` | 保留主错误及后续清理失败，包括 start/stop 和 pipe close，不覆盖首错 |
| `BatchDeploymentFailed { cause, rollback }` | 批量部署成员提交或启动失败时保留原始错误及回滚错误，包含单成员批次 |
| `DeploymentCleanupFailed { deployment_id, cause }` | 批量回滚、组停止、父部署清理和实例关闭汇总时标出失败部署，并保留原始错误 |
| `CleanupFailed` | 多成员组汇总成员清理错误。实例关闭汇总排空、根部署清理、Worker、阻塞池与 EventLoop 的线程回收错误 |

带 `cause` 的错误可用标准 `Error::source` 继续查看原始错误。
任务取消、业务失败、类型错误、请求超时、panic、关闭超时仍保持各自的结构化错误类型。

### 锁中毒后的行为

线程在持有标准库互斥锁或读写锁的写锁时发生 panic，可能使锁中毒。框架按锁保护的数据分别处理。

| 受影响的数据 | 可观察结果 |
|---|---|
| 部署、作用域和资源登记 | 拒绝受影响的新登记。清理仍会释放可确认归属的资源，并在停止或关闭结果中保留故障。详见[部署查询](lifecycle.md#查询和停止部署) |
| 异常处理器 | 回退到框架日志，关闭时释放处理器并报告故障 |
| 诊断明细 | 登记表中毒后停止读写样本，只按 ID 清理已有记录。原子计数、线程采样、业务请求和任务唤醒仍可继续 |
| Worker 调度器 | 停止从损坏的队列取任务。内部状态断言仍可能触发 panic，框架不保证修复已经损坏的调度状态 |
| 阻塞池队列 | 拒绝提交。未开始的闭包在来源 Context 下释放，等待者收到执行错误，实例关闭保留 `blocking_queue` 锁中毒错误 |

诊断登记表不可用时，快照的部署、消费者和队列统计为零，任务、部署和队列明细为空。开启队列明细时，`queue_details_truncated` 为真。此时 `enabled` 仍反映配置，`close_stage` 暂时显示 `Disabled`，实例关闭完成后仍显示 `Closed` 或 `Failed`。判断清理是否完成请等待 `wait_closed().await`。

## 相关主题

[生命周期与关闭](lifecycle.md)、[验收与测试组织](testing.md)。
