# 部署与资源管理实施记录

本文保留历史调研及仍适用的资源管理设计。原服务监督方案见提交 `e05cc54`。当前应用自行管理业务就绪、任务结果和退出策略，框架提供[部署、任务及显式关闭](../docs/lifecycle.md)。

## 取证范围

- 框架基线 `b260e68`，下游 `../agent-cluster` 基线 `dc4493d`。两边取证时工作区干净。下游 `Cargo.toml:21` 以路径依赖相邻的 vertx-rs，版本约束为 `=0.3.0`。下游 `todo.md:55` 记录的联调代码为 `e3dc3af`，与本次下游基线在 `src/` 和 `Cargo.toml` 没有差异。
- 下表路径相对 `../agent-cluster/`。结论来自源码、配置和已有用例。未在生产环境测量，也没有证据证明已发生泄漏或容量耗尽。下游已有记录仅用来确认使用方式。
- [设计索引](../docs/index.md)和 [AGENTS.md](../AGENTS.md) 已更新，区分“有真实下游”和“无需兼容旧接口”。

| 下游代码 | 观察到的行为 | 对设计的约束 |
|---|---|---|
| `src/runtime/lifecycle.rs:14–50,67–110` | 三个具名服务。调度器注册容量 128 的 WAKE 邮箱。两个监控循环对特定存储错误延迟 500 ms 重试 | 就绪条件与可重试错误由服务定义 |
| `src/runtime/lifecycle.rs:52–65,113–157` | `ServiceTask` 保存句柄和执行信息。顺序部署三个服务，再用三条 `watch` 分支等待首个退出。外层还监听数据库线程、SIGTERM 和 SIGINT | 应用组合任务结果和系统信号 |
| `src/runtime/scheduling.rs:73–155,219–241` | 阶段任务用 `FuturesUnordered` 回收业务结果和租约。调度循环还处理消息、定时扫描和连接完成 | 短任务正常完成不应触发服务故障，业务事件循环继续用 Tokio 和 futures |
| `src/runtime.rs:124–158,161–196`、`src/runtime/database.rs:58–83,94–130` | 运行时关闭后才回收 SQLite 线程。数据库出队时再次检查准入 | 外部线程、业务提交点和执行租约归应用 |
| `src/runtime/diagnostics.rs:12–74,104–145` | 异常与服务退出分开记录。回调使用 `try_lock`，采样时形成 CLI 输出 | 框架提供关联字段，应用选择脱敏、存储和展示方式 |

## P0-1 · 应用负责服务管理

原调研发现，完成任务句柄的交接时，心跳的首次数据库写入或依赖探测可能尚未完成。多个服务顺序启动时，应用还要观察已启动任务的退出。处理方式由应用根据依赖关系决定。

- 需要部署成功时就能接活的服务在 `start` 内完成初始化，失败时通过返回值触发回滚。
- 长期运行的工作使用 `ctx.spawn`。需要观察结果时保留 `TaskHandle`，由应用将任务完成与其他服务、系统信号一起等待。
- 应用决定重试、停止部署或关闭整个实例。任务返回与部署清理完成是两个不同的事件。

## P0-2 · 生命周期与资源归属

### 问题与保留项

已有 [WorkScope](../src/scope.rs) 协调准入、停止和资源登记，[清理流程](../src/vertx/lifecycle.rs) 等待任务、blocking 与子部署。与[批量回滚](../src/deployment_group.rs)相比，[子部署汇总](../src/vertx/lifecycle.rs) 只收集错误值，[根部署汇总](../src/vertx/shutdown.rs) 也直接推入错误。多个部署返回相同错误时，调用方未必能判断谁清理失败。

需要避免把任务返回、任务析构、部署停止和实例关闭当作同一个完成点。

| 资源 | 当前归属和释放 | 实施要求 |
|---|---|---|
| `ctx.spawn`、`ctx.handle().spawn` | 沿用原作用域。丢弃 TaskHandle 不取消 | 应用自行保留需要观察的任务句柄 |
| [vertx.spawn 和 new_context](../src/vertx/services.rs) | 归实例，部署停止后可继续 | 部署范围的工作通过 ctx 提交 |
| [Deployment](../src/deployment.rs) 和子部署 | 丢弃已交付句柄不停止。[未交付的部署](../src/vertx/submission.rs) 取消等待会发起停止 | 保持 `begin_stop`、`stop`、`wait_stopped` 的发起与观察区别。等待者取消不撤销清理 |
| [Subscription](../src/eventbus/consumer.rs) 和 [Receiver](../src/eventbus/receiver.rs) | 丢弃前者仍消费，丢弃后者退订。注销路由与等待在途回调结束是两件事 | 任务持有的 Receiver 随任务释放。作用域登记的回调订阅仍由显式注销或部署停止回收 |
| [blocking](../src/context/blocking.rs) | 排队可标记取消，已开始无法抢占，丢弃等待者不会中断闭包 | 排队取消可能要等出队才释放捕获值。运行中的许可和租约必须随闭包存活。停止清理阶段的 blocking 单独等待 |
| 应用线程和外部资源 | SQLite、遥测线程和业务租约由下游持有 | 框架只承诺自身工作收尾。应用在 `vertx.close().await` 完成后清理外部资源 |

### 方案

1. 在[任务登记](../src/scope.rs)时检查准入。提交被拒撤销登记，先停止后补挂 AbortHandle 时仍需取消任务。
2. [ContextFuture](../src/context/future.rs) 和 [Worker 完成路径](../src/worker_pool/task.rs) 保证任务结果在用户状态析构后交付。
3. 开始停止时封闭准入，锁外取消、注销资源、唤醒观察者。等待子部署和 blocking 后执行 stop、析构并等待清理作业。构造或 start panic 跳过用户 stop。
4. [批量部署](../src/vertx/deploy.rs) 负责本批回滚。应用发起的多个独立根部署由应用决定停止顺序，也可通过 [`vertx.close().await`](../src/vertx.rs) 整体关闭。
5. 启动失败与回滚失败沿用已有聚合错误。汇总子部署、根部署与批量成员的清理错误时，用 [DeploymentCleanupFailed](../src/error.rs) 携带部署 ID。关闭成功以[执行器完成 join](../src/vertx/shutdown.rs) 为准。

**收益**　故障可以尽早处理，资源是否释放仍有可靠的等待点。既有普通任务和回调订阅的所有权不变。

**风险**　锁内唤醒可能重入注册表。先报告成功再发生析构 panic 会让不同观察者看到冲突结果。同步代码不返回时无法承诺固定时间内完成关闭。

**验收**

- [x] 用屏障或通道控制“登记与停止”“任务结束与停止”“回滚与实例关闭”交错顺序。同一部署只执行一次 stop，所有外部等待者得到相同清理结果，自等待无副作用。
- [x] 让两个子部署或两个根部署返回相同清理错误，逐项核对 ID、原始原因与包装层数。验证启动失败同时伴随子部署或 stop 失败时保留各自错误和 ID。中断启动等待后可从观察点确认资源已释放。
- [x] 分别验证主动退订、作用域停止、持有旧 Receiver 或等待入队 时的资源释放。等待中的发送不可转投同名新订阅，清理后相关任务、路由和作业计数回到基线。
- [x] 阻塞作业区分排队取消与已运行，取消等待者后许可不提前归还。用析构标记验证终态通知顺序，不能只看快照计数。

## P1-4 · 具名闭包与部署入口

**问题**　[部署入口](../src/vertx/deploy.rs)把七个方法同时提供给 Vertx 和两类 Context。对象可重写 `name()`，两个闭包却固定叫 `event_loop_initializer` 和 `worker_initializer`。下游 `src/runtime/lifecycle.rs:69–111` 为三个服务共用一个类型，除了命名，还要保存 Host、传递句柄和选择循环。

**方案**　把原来内部的部署目标并入 `DeploymentBuilder`。实例和两种 Context 都通过 `deployer()` 创建一次性配置。只公开实际需要的 `name(...)` 配置，其他部署参数保持强类型。下表是当前入口。

| 用法 | 目标写法 | 约束 |
|---|---|---|
| 直接部署对象 | `vertx.deploy(v)`、`ctx.deploy_worker(v)` | 保留两个常用快捷入口，内部走相同提交路径 |
| 具名对象、工厂 | `deployer().name("catalog").deploy(v)` 或 `.deploy_worker(v)`、`.deploy_with_factory(factory)` | 工厂仍在目标线程构造，可产出本地对象 |
| 只初始化 | `deployer().name("scheduler").start(async move \|ctx\| { … })`、`deployer().start_worker(init)` | EventLoop 借用 Context，Worker 取得拥有所有权的 Context |
| 批量 | `deployer().deploy_many(n, factory)`、`deployer().deploy_workers(n, factory)` | 保持成员序号、独立 ID、顺序启动和失败回滚 |

- 将原来的两个启动闭包、工厂和两个批量入口移到 Builder，避免在三个宿主类型上继续增加 `_named`、`_with_options` 组合。保留两种执行器的静态约束，不使用 `worker: bool`、通用 JSON 配置或动态装箱来抹平差异。
- 显式名称优先，配置时拥有字符串，拒绝纯空白名。显式命名时不再调用对象的 `name()`。未指定时沿用对象的业务名或类型名，闭包保留原默认名。批量共享展示名，定位使用 DeploymentId。提交前已知的名字从 Queued 起可见。
- Builder 在创建时捕获原部署目标与父 ID，只持弱实例引用。首次 poll 才准入，父部署已停止时拒绝，不能降级成根部署。直接部署和 Builder 复用 [submission](../src/vertx/submission.rs)。
- 保留 `ctx` 与 `vertx` 的归属差异、`_local` 的线程约束，以及 [手动接收和回调注册](../src/eventbus/registration.rs) 的不同所有权。它们没有真实的重复语义。

**收益**　下游可在同一处写出服务名和注册邮箱。需要自定义异步 stop 的服务继续实现 Verticle。

**风险**　无配置闭包会多写一层。实施时并排检查最短示例、具名服务和批量部署的调用点，避免把复杂度转嫁给常用路径。显式名称绕过 `name()` 必须写进契约。

**验收**

- [x] 同一套配置用于实例、父 Context、两种执行器。动态名称离开原作用域后仍可读，重名可按 ID 区分。验证显式覆盖、默认名、空白拒绝和批量回滚。
- [x] 编译用例证明 EventLoop 支持本地状态，Worker 拒绝跨 await 持有 `!Send`。跨线程等待不改变父子归属。
- [x] 同步更新仓库内调用点、Rustdoc、示例及主题文档。旧入口不留兼容层。

## P1-5 · 结构化异常与诊断

**问题**　[异常分派](../src/context/exception_handler.rs) 内部拿得到来源、Context、部署和当前任务 ID，自定义回调只收到 `&VertxError`。[ExecutionInfo](../src/execution_info.rs) 没有 TaskId 和服务名。下游在 `start` 里捕获执行信息，另从任务句柄取 ID。启动时的物理线程不能代表后续 blocking 或 Worker 的实际出错位置。任务 panic 同时能被异常回调和等待者观察到，直接相加会重复计数。

**方案**

1. 将实例和 Context 异常回调统一改成借用的 `&ExceptionEvent<'_>`。包含实例 ID、可选部署 ID 与名称、ContextId、可选 TaskId、来源、实际执行位置、错误引用。来源基于已有 `ErrorSource`，用 `ErrorPhase` 区分构造、启动、调用、轮询、停止和析构。没有任务身份时留空，禁止拿启动任务的 ID 补位。
2. 默认日志记录来源、阶段和 `error.kind()`，省略原始 panic 文本、业务错误详情、消息体和 headers。
3. 保留 Context 优先、实例兜底、缺省日志和回调 panic 隔离。用户回调在锁外同步执行，禁止等待队列或进行 I/O。异常路由见[诊断](../docs/diagnostics.md#异常路由)。

**收益**　应用无需保存启动时的执行快照来还原异常现场。框架不需要依赖下游 telemetry、JSON 或业务错误库。

**风险**　同步回调可能拖慢执行线程。跨线程复制错误可能延长业务数据寿命。默认日志脱敏不涵盖应用自己的日志或 Rust 进程 panic hook。

**验收**

- [x] 验证任务、blocking、消息、启动和停止阶段的身份与来源。两个同名部署出错仍可区分，blocking 的物理线程标记正确。
- [x] 同一次任务 panic 在异常通道只报告一次。业务错误不抬高框架异常计数。独立清理错误既不被覆盖，也不重复上报。
- [x] 关闭诊断后仍能观察故障。回调重入、替换、panic 不阻塞清理。用带敏感样例文本的错误检查框架默认日志和快照。

### 生产环境异常处理计划

| 顺序 | 策略 | 验收标准 |
|---|---|---|
| 1 | 框架默认使用 `unwind` | EventLoop 和 Worker 上的消息处理器 panic 后，当前消息失败，下一条仍能成功 |
| 2 | 受管 panic 始终采集现场 | 在展开前保存文件、行、列和原生堆栈。关闭采样或设置 `RUST_BACKTRACE=0` 仍能定位。异常回调与等待者共享同一次捕获 |
| 3 | 普通业务错误使用 `Result` | 任务业务错误交给等待者，`request.fail` 交给请求方。两者都不触发 panic 策略 |
| 4 | 强一致性业务由应用选择 `abort` | 独立子进程验证先打印位置与堆栈，再终止整个进程。默认实例不改变进程的退出策略 |
| 5 | Release 保留行号 | 用 `cargo run --release --example error_handling` 核对故障行，并说明独立应用的工作区配置 |

[运行配置和限制](../docs/diagnostics.md#定位异常与选择退出策略) · [错误路由与进程测试](../tests/integration/errors.rs) · [捕获和线程退出测试](../src/diagnostics/failure.rs)

## P1-6 · 资源隔离与背压

**问题**　固定 Worker 线程数只限定并行执行数量。邮箱容量只限定该订阅已占用的槽位。二者都无法约束所有等待者及其持有的消息、租约和内存。

| 资源 | 框架取证 | 当前边界与建议 |
|---|---|---|
| 异步任务 | [EventLoop 命令通道](../src/eventloop/thread.rs)、[Worker 队列](../src/worker_pool/scheduler.rs) | 跨线程命令无界，Worker 存活任务和就绪队列没有业务上限。生产者应先取许可再 spawn，避免先生成无限个等许可的任务 |
| 阻塞作业 | [有序队列](../src/context/blocking.rs)、[共享池](../src/worker_pool/scheduler.rs) | 有序只约束顺序，普通 Worker 和 blocking 共享线程。按业务类别在提交前限额，许可值移进闭包 |
| 消息 | [消费者配置](../src/eventbus/options.rs)、[等待与预留](../src/eventbus/queue.rs) | 默认每订阅 256 个槽、回调并发 1。已出队处理、预留槽、正在等空位的生产者分开计算。容量按条数，未限制字节 |
| 请求 | [请求投递](../src/eventbus/delivery.rs)、[回复取消](../src/eventbus/request.rs) | 默认 30 秒覆盖排队和回复。请求方等待量无全局上限，超时不撤回已入队请求。下游生产路径只用单向唤醒，尚无证据要求新增请求调度器 |

**下游事实**

- `src/runtime.rs:30–34,126–136` 配置 2 条 EventLoop、6 条 Worker，文件、控制读取、探测的许可分别为 4、1、1。`src/runtime/blocking.rs:47–60` 先获取许可，再将许可移入闭包。它限制这三类已提交作业，但不能物理预留线程，三类同时饱和也可能占满 6 条 Worker。
- `src/runtime.rs:55–70`、`src/scheduler/wake.rs:22–50`、`src/runtime/scheduling.rs:219–241` 将 WAKE 当作提示。失败后清除 pending，定时扫描间隔 150 ms，错过节拍时跳过。`try_send` 的所有错误当前都进入同一失败计数，**不能把这个计数解释为邮箱已满**。
- SQLite 普通队列 128、控制队列 64，连续 8 次控制操作后尝试普通工作。该优先策略依赖业务含义，保留在 `src/runtime/database.rs:94–130`。调度器对准备、连接、结算的预算与工作线程容量不同，也保留在应用。

**方案与过载契约**

| 操作 | 满载时 | 超时、取消与恢复 |
|---|---|---|
| 可合并通知 | `try_send` 立即返回消息和错误类型 | Full 可合并并等下次唤醒。NoConsumer 看服务状态，TypeMismatch 报配置错，Closed 停止向原目标重试。广播检查丢弃数 |
| 必须等待的单播 | `send` 只选一次订阅。会等待自身的满队列返回 `WouldDeadlock` | 用 Tokio 截止时间限制等待。原路由关闭后等待失败。需要保留正文供重试时使用 `try_send` |
| 等待回复 | 发送方先限制并发，按总截止时间把剩余预算传给请求 | 等待额度和发送不能各用一次完整超时。取消后释放调用方额度，服务端可用 `ReplySender::closed()` 提前退出。服务端并发另行限制 |
| 异步任务或 blocking | 上游用 `try_acquire_owned` 拒绝，或在有界来源上用 `acquire_owned` 等待，同时监听停止信号 | 未提交就取消直接退出。许可随实际任务释放。排队 abort 不保证立即释放，运行中的 blocking 不可抢占。释放后允许新工作，停止后不得重新准入 |

首版**不新增通用作业池、分组调度器或全局 spawn 限额**。现有示例演示按地址限制排队数量，停止、超时和等待者取消另见集成测试。使用 [已有队列和 blocking 指标](../src/diagnostics/snapshot.rs) 区分积压位置。`waiting_replies` 通过析构守卫统计已成功入队且仍在等待回复的调用方，不等同于仍在执行的服务端工作。

只有多个使用方重复实现同一套“按组准入、等待上限、停止唤醒、取消后准确归还和按组观测”，且示例无法解决实际误用，再评估受管作业限制。若需求是严格保留线程，应另行评估执行隔离，信号量本身无法保证。

**收益**　调用方能按消息重要性选择拒绝或等待，并正确估算队列外的占用。保留现有同步提交的简单路径。

**风险**　在任务内部等许可仍可能堆积。持有许可再递归等待同组资源会造成死锁。超时后盲目重试可能重复业务写入。全局硬上限可能挡住停止和清理所必需的工作。

**验收**

- [x] 框架内用容量 1 的邮箱验证立即拒绝、等待、超时、取消等待和重新准入。分别断言排队、预留、等待数，停止后不遗留等待者。
- [x] 用受控闭包验证等待者先退出时作业仍占许可，作业结束才允许下一项。显式取消排队作业后不执行业务闭包，最终归还许可。
- [x] 区分请求在入队前和入队后超时。取消请求不改变已经提交的业务事实，迟到回复不影响下一条请求。文档说明额度等待和请求共用一个截止时间。

## 验收入口

| 关注点 | 可复核的代码 |
|---|---|
| 任务结果与显式关闭 | [实例测试](../tests/integration/facade.rs)、[关闭示例](../examples/graceful_shutdown.rs) |
| 同名部署、父子归属、清理错误 | [部署管理](../tests/integration/deployment_management.rs)、[部署树](../tests/integration/deployment_tree.rs)、[并发关闭](../tests/integration/shutdown.rs) |
| 错误边界和日志脱敏 | [异常测试](../tests/integration/errors.rs)、[日志传播](../src/deployment/tests/tracing_propagation.rs) |
| 限额、取消和超时 | [文件与指令分开接收示例](../examples/admission_limits.rs)、[阻塞作业](../tests/integration/blocking.rs)、[请求等待](../tests/integration/typed_request.rs) |

当前检查命令见[测试指南](../docs/testing.md)和[仓库开发约定](../AGENTS.md)。
