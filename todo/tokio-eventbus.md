# vertx-rs Rust / Tokio 原生化改进计划

基线 `5fd2635`，Rust 1.100.0。只改 vertx-rs，不改 agent-cluster。不提供历史 API 兼容层，不自动提交或发布。依据 [设计索引](../docs/index.md) 和 [验收约定](../AGENTS.md)。

```text
P0 行为和性能基线
 ├─ P1 受管任务 ── P2 Tokio Time ─────────────────────────┐
 └─ P3 自等待 ── P4 Receiver ── P5 Handler ── P6 回复 ── P7 Codec
                                                         ↓
                            P10 后续评估 ← P9 验收 ← P8 文档与诊断
```

## 设计边界

- Tokio 提供 Future、时间、通道、IO 和 select。框架负责调度、资源归属、部署、路由和错误隔离。优先使用已有依赖。
- 保持 EventLoop 线程亲和性和 !Send 支持，Worker 与 blocking 共享固定池，同 Context 的普通 poll/drop 互斥。每轮 poll 和 drop 恢复 Context、Span、Dispatch，guard 不跨 await。
- 停止与准入原子协调，注册表锁外唤醒、取消和释放用户状态。失败回滚保留清理错误，完成通知晚于用户析构。显式关闭等待 join，拒绝等待自身。取消不抢占同步代码。
- 以下条目通过测试或检查后打勾。P10 单独评估。

## P0　建立基线

- [x] 记录公共接口、测试、示例和任务、消息、关闭性能。使用相同工具链、并发配置和诊断开关比较前后结果。
- [x] 回归正常停止误报 TimerCancelled、串行自请求超时后迟到回复、合法并发嵌套请求、消息完成交错、停止与回滚析构。用就绪信号控制时序，潜在同步死锁用限时子进程。

## P1　受管任务

- [x] `VertxHandle::spawn` 提交独立的实例任务，返回 `Result<JoinHandle<T>>`，Future 和 T 为 Send + 'static。用 `ctx.spawn` 将任务绑定到当前 Context。
- [x] 通过 `ctx.capture_task_scope()` 回派任务，用 `wait_for_stop_signal()` 等待停止。`run_until_stopping(F)` 捕获调用时作用域，支持借用、!Send、!Unpin，返回 `Option<F::Output>`。同轮停止优先，丢弃等待中的 Future。
- [x] 区分协作退出和 `JoinHandle::abort` 中止，丢弃任务句柄只分离等待者。验证 Context、析构、异常和取消。

## P2　时间交回 Tokio

- [x] 移除 sleep、timer、periodic、set_timer、set_periodic 及 Timer、Periodic、TimerHandle、TimerCancelled 和专用模块。无新时间驱动或 Timer 配置。
- [x] 迁移到 sleep、sleep_until、interval、interval_at、timeout、timeout_at、select!。明确首次触发、Skip/Burst/Delay、固定延迟和业务重试。独立退出信号只在两轮之间检查，允许当前业务完成。
- [x] 验证 EventLoop、Worker、虚拟时间、Rc 状态和正常退出无异常上报。

## P3　自请求和迟到回复

- [x] 选择目标后、等待容量前拒绝串行处理器向自身请求，返回 WouldDeadlock 且不入队。保留自身满邮箱保护，同 Context 的其他订阅及并发嵌套可用。跨订阅循环由总超时限制。
- [x] 请求超时覆盖准入和回复。已入队消息不撤回、不重投。显式回复保留 ReplyClosed，自动回复迟到只记诊断。

## P4　受管 Receiver

- [x] subscribe / subscribe_requests 及 _with_capacity 版本注册单消费者，分别接收 `Message<T>` 与 `Request<Q,R>`。recv 返回 `Result<Option<M>>`。在 start 注册后可交给同 Context 任务，逐次 poll 检查归属，错误环境返回 ContextMismatch，关闭返回 None。
- [x] recv 支持 select! 取消安全。close / Drop / 作用域停止摘路由、关闭准入、唤醒双方、释放排队消息和回复句柄。外部保留 Receiver 不拖住清理。
- [x] 共用有界 mpsc、许可、诊断及路由。实际消费任务明确后才检查自等待。直接消费由调用方负责错误边界，可显式包装 Future 传播消息追踪。

## P5　受管 Handler

- [x] `on_message` 和 `on_request` 返回 `Subscription`，与 Receiver 共用邮箱和注销机制，保留单条错误与 panic 隔离、追踪、在途处理收尾。
- [x] 默认容量 256、每订阅在途 1。并发显式开启，按出队顺序启动，允许交错完成。多个订阅共享状态时可用单个 select! 循环。

## P6　发送与回复

- [x] `respond` 和 `respond_with_options` 的处理器从 Q 返回 `Future<Output=R>`，支持领域 Result。保留 Request、ReplySender 的一次性回复、转交、延迟回复与 headers。
- [x] try_send 满时立即返回，`TrySendError<T>` 保留原消息并区分满、无消费者、协议冲突、关闭。继续轮询选一，不改投。
- [x] send 等待容量，publish 对满邮箱丢本次新消息、取得许可后才 Clone，报告成功和丢弃数量。无订阅者返回两个零。

## P7　协议与路由分层

- [x] 地址精简为 `MessageAddress<'a,T>` 和 `RequestAddress<'a,Q,R>`。保留借用地址、协议检查、重绑及可选 headers。移除 LocalTransform 和 Identity，业务使用 From、TryFrom 等转换。
- [x] 新增独立 workspace crate vertx-rs-codec，迁移字节、UTF-8、大端整数与请求适配器，精简 VertxBuilder。核心不依赖适配层，迁移 TCP 和编解码示例。

## P8　API、诊断与文档

- [x] 公开 eventbus 模块，根目录仅导出高频 API。增加在途数、迟到及自动回复失败、立即发送拒绝诊断，保留消息关联、排队及处理时间。任务复用通用诊断。
- [x] 更新 README、CHANGELOG、设计文档、示例、独立项目及适配器。说明原生通道选型、任务归属、取消安全性、虚拟时钟和跨 runtime 行为。
- [x] 新增 counter、supervisor、typed_service，分别验证单一状态所有权、多事件组合和类型化服务。

## P9　验收

- [x] workspace 构建、tests、doctests、Clippy -D warnings、格式、missing-docs、rustdoc、打包、git diff --check。运行全部核心与适配器示例、独立项目的格式和 Clippy 检查及 10 轮 HTTP 启停。
- [x] 覆盖准入竞争、失败回滚、注销、满队列、取消、错误隔离、追踪恢复和线程 join。更新 CI，本地仅 macOS，Linux 由远程 CI 运行。
- [x] 同机比较 1,000 / 10,000 任务提交、采样、关闭，比较 mpsc、Receiver 和 Handler 吞吐、串行与并发请求延迟、背压和取消。记录差异及验证限制。

## P10　后续独立评估

- [x] 2026-12-13 完成独立评估。保留现有接口。[性能实施记录](runtime-performance.md#实施与验收记录)单列运行时改动与实测结果。

| 候选 | 结论 |
|---|---|
| `Verticle::run` | 保留 `start` / `stop`，启动就绪、常驻工作与异步清理各有明确时机 |
| `run_on_context` | 捕获 `ctx.capture_task_scope()` 后通过 `TaskScope::spawn` 回派，沿用现有任务取消和等待语义 |
| Receiver 实现 Stream | 保留 `recv` 和 `recv_traced`。需要先明确 Context 错误后能否继续读取，以及手动追踪如何传递 |
| Handler 回调简化 | 同步和异步回调共用 `on_message` 和 `on_request`，延后注册用 `ConsumerBuilder::register` |
| 任务名称和调度延迟 | 保留任务 ID 与 `ready_queue_wait`，在基准统计等待分位数，暂不为每个任务保存名称 |
| 其他路由策略 | 保留轮询和预绑定 Sender。扩大缓存、原子游标在冷地址负载有回退 |

本轮不新增 Cron、持久化、分布式路由、自动重试或额外线程池。

## 执行记录

2026-12-12 在 Apple M4、macOS 27.2.1、Rust 1.100.0 上完成 P0–P9。P10 未实施。只在本机验证 macOS，远程 CI 尚未触发。

### 接口和示例对照

| 基线 `5fd2635` | 现在 | 示例 |
|---|---|---|
| 专用 Timer、Periodic、TimerHandle 和回调 | `spawn` 加 Tokio Time 与 `run_until_stopping` | [周期广播](../examples/timers.rs) |
| 单向、请求均在 Handler 中处理 | 可在原 Context 上直接接收，也可交给受管 Handler | [计数器](../examples/counter.rs)、[多事件循环](../examples/supervisor.rs) |
| 显式的 RequestMessage 和 TypedReplyHandle | `respond` 自动回复，或使用 `eventbus::Request` 和 `ReplySender` | [类型化回复](../examples/typed_service.rs)、[延迟回复](../examples/deferred_reply.rs) |
| 按地址声明转换，核心库提供编解码 | 传递 Rust 值，应用在协议边界转换，Codec 独立 | [字节协议](../adapters/codec/examples/tcp_framed_request.rs) |

### 基线和回归

| 原有行为或复现条件 | 实施结果 |
|---|---|
| `5fd2635` 的 307 项测试通过。部署协作退出仍触发 `TimerCancelled` | 原生 Tokio 时间加受管任务，正常停止不触发错误回调 |
| 默认在途 16 时，第一条阻塞，第二条先回复。显式串行后，自请求等待 80 ms 超时，随后又触发 `ReplyClosed` | 默认在途 1，自请求入队前拒绝。并发 2 的嵌套请求可完成 |
| 外部发送线程已入队但仍卡在唤醒回调，部署提前报告结束 | 新用例先复现失败。准入时绑定队列清理令牌，最后一个已提交的发送和队列析构结束后才能完成停止 |
| 收发使用不同的 tracing 订阅器，取消处理 Future 时父 span 在错误的订阅器中释放并触发 panic | 保存 span 对应的 Dispatch，覆盖 poll、drop、丢弃消息和启动失败回滚 |

手动邮箱的关闭回调使用一个类型擦除的 `Box<dyn FnOnce() + Send>`。同一路由表要关闭不同消息类型的队列，且调用方可能在部署结束后继续持有接收器。回调只在注册时保存一次，锁外取出、释放缓冲消息，队列仍保存具体的 Rust 类型。未引入 unsafe 或新的第三方库。

### 验收结果

| 项目 | 结果 |
|---|---|
| 构建、Clippy、格式、missing-docs、rustdoc、差异检查 | 工作区通过，独立项目格式和 Clippy 通过 |
| 测试 | 315 项通过，含核心单测 115、集成 195、Axum 4、Codec 1。另有 34 项文档测试通过 |
| 重复运行 | 20 项时间、Receiver 和追踪集成测试连续 10 轮通过 |
| 应用验证 | 核心 17 个、Codec 3 个、Axum 1 个示例运行通过。独立项目通过 10 轮 HTTP 启停及端口复用 |
| 打包 | 三个 crate 均已打包并通过解包编译，未发布。原有本地锁文件对 pin-project-lite 0.2.17、serde 系列 1.0.229 提示已撤回。独立副本重新解析到 0.2.19 和 1.0.230 后，全目标检查、315 项测试和打包均通过，无撤回警告 |

### 同机测量

下表按基线 → 本轮记录，关闭和开启诊断分别测试。两次构建使用同一组依赖版本。复制相同的基准到基线，仅适配导入路径，并跳过基线没有的 Receiver。各版本串行运行，未启动日志订阅器。结果只代表本机这组负载，不作为性能保证。

`cargo bench --bench runtime` 每组预热两轮，采样七轮取中位数。提交包含首次 poll，快照为一轮 128 次采样的均值。回收从发出完成信号到任务返回，关闭另计停止部署和实例 join。

| EventLoop | 诊断 | 任务 | 提交 ms | 快照 µs | 回收 ms | 停止和关闭 ms |
|---:|---|---:|---:|---:|---:|---:|
| 1 | 关 | 1,000 | 0.541 → 0.522 | 0.014 → 0.014 | 0.443 → 0.437 | 0.074 → 0.073 |
| 1 | 关 | 10,000 | 5.716 → 5.441 | 0.016 → 0.015 | 5.208 → 5.196 | 0.130 → 0.127 |
| 1 | 开 | 1,000 | 0.736 → 0.742 | 0.061 → 0.071 | 0.681 → 0.697 | 0.088 → 0.108 |
| 1 | 开 | 10,000 | 7.386 → 7.311 | 0.081 → 0.083 | 7.705 → 8.101 | 0.127 → 0.132 |
| 2 | 关 | 1,000 | 0.431 → 0.440 | 0.016 → 0.017 | 0.394 → 0.401 | 0.102 → 0.104 |
| 2 | 关 | 10,000 | 4.228 → 4.057 | 0.014 → 0.015 | 3.914 → 3.772 | 0.131 → 0.135 |
| 2 | 开 | 1,000 | 0.648 → 0.635 | 0.070 → 0.073 | 0.824 → 0.852 | 0.107 → 0.108 |
| 2 | 开 | 10,000 | 6.397 → 6.644 | 0.074 → 0.109 | 9.312 → 9.531 | 0.134 → 0.145 |

`cargo bench --bench messaging` 每组预热一轮，采样五轮取中位数。应用单发送方，接收端一个 EventLoop。单向消息每轮 20,000 条，容量 256，Handler 固定串行。并发列只影响 2,000 次请求的调用方上限和服务端在途数。请求列为每轮平均往返耗时的中位数。取消列测量满邮箱时首次 poll 后立刻丢弃发送 Future，重复 20,000 次，检查预留和等待归零。

| 诊断 | 请求并发 | mpsc 万条/s | Handler 万条/s | Receiver 万条/s | 请求 µs | 取消 ns |
|---|---:|---:|---:|---:|---:|---:|
| 关 | 1 | 840.2 → 848.5 | 133.5 → 138.5 | 135.6 | 13.44 → 13.42 | 156 → 156 |
| 关 | 16 | 808.6 → 861.7 | 130.7 → 135.1 | 145.9 | 11.35 → 11.44 | 156 → 157 |
| 开 | 1 | 875.9 → 861.9 | 129.4 → 139.3 | 125.4 | 13.38 → 13.48 | 165 → 166 |
| 开 | 16 | 902.6 → 854.5 | 128.7 → 134.9 | 124.0 | 11.80 → 12.01 | 167 → 168 |

- 单向通信只需一个已知端点时，优先选 Tokio mpsc。本轮每秒约 849–862 万条，带路由的 Receiver 和 Handler 约 124–146 万条。Receiver 方便在一个循环里组合状态、消息和时钟。
- 诊断开启、请求并发 16 时，平均往返从 11.80 µs 到 12.01 µs。满队列取消耗时差异为 0–1 ns。此处只测显式相同并发度，实际服务切换到默认串行后要按业务耗时重新选择并发度。
- 开启诊断、两个 EventLoop 和 10,000 个任务时，快照从 0.074 µs 到 0.109 µs，任务回收从 9.312 ms 到 9.531 ms。没有测生产流量、长尾延迟或持续高负载，无法由这组数据判断生产容量。
- 直接接收使用最近一次轮询邮箱的任务识别自等待。首次轮询前以及跨订阅的请求循环仍需由应用避免，并设置超时。
