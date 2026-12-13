# 常驻服务监督与资源管理实施计划

**先让应用知道哪个服务何时就绪、何时退出，再简化写法。** 部署支持可选的关键任务监督，继续用现有作用域回收资源。框架报告事实，应用决定继续运行、停止、重启或退避。

已按以下五步实施。各节“问题”描述改动前的取证结果，链接指向当前模块。仅覆盖 P0-1、P0-2、P1-4、P1-5、P1-6。允许破坏性调整，不留兼容别名。下文的验收均在 vertx-rs 内完成，不安排下游回归或 P2。

| 顺序 | 交付 | 判断 |
|---|---|---|
| 1 · P0-2 | 固定任务结束、停止、回滚的先后关系 | 保留现有清理机制，先补齐监督需要的完成通知 |
| 2 · P0-1 | 关键任务、就绪通知、首个退出原因 | 让部署本身提供可等待的状态，去掉应用转交任务句柄的通道 |
| 3 · P1-5 | 结构化异常上下文 | 和监督共用身份信息，避免重复上报 |
| 4 · P1-4 | 具名闭包与统一部署配置 | 先收敛部署入口，保留 EventLoop 和 Worker 的类型差异 |
| 5 · P1-6 | 容量边界、过载处理、资源隔离示例 | 复用现有队列、Tokio 许可和截止时间，暂缓新增作业限流器 |

## 取证范围

- 框架基线 `b260e68`，下游 `../agent-cluster` 基线 `dc4493d`。两边取证时工作区干净。下游 `Cargo.toml:21` 以路径依赖相邻的 vertx-rs，版本约束为 `=0.3.0`。下游 `todo.md:55` 记录的联调代码为 `e3dc3af`，与本次下游基线在 `src/` 和 `Cargo.toml` 没有差异。
- 下表路径相对 `../agent-cluster/`。结论来自源码、配置和已有用例。未在生产环境测量，也没有证据证明已发生泄漏或容量耗尽。下游已有记录仅用来确认使用方式。
- [设计索引](../docs/index.md)和 [AGENTS.md](../AGENTS.md) 已更新，区分“有真实下游”和“无需兼容旧接口”。

| 下游代码 | 观察到的行为 | 对设计的约束 |
|---|---|---|
| `src/runtime/lifecycle.rs:14–50,67–110` | 三个具名服务。调度器注册容量 128 的 WAKE 邮箱。两个监控循环对特定存储错误延迟 500 ms 重试 | 就绪条件与可重试错误由服务定义 |
| `src/runtime/lifecycle.rs:52–65,113–157` | `ServiceTask` 保存句柄和执行信息。顺序部署三个服务，再用三条 `watch` 分支等待首个退出。外层还监听数据库线程、SIGTERM 和 SIGINT | 统一任务退出，保留应用对异构事件的选择权 |
| `src/runtime/scheduling.rs:73–155,219–241` | 阶段任务用 `FuturesUnordered` 回收业务结果和租约。调度循环还处理消息、定时扫描和连接完成 | 短任务正常完成不应触发服务故障，业务事件循环继续用 Tokio 和 futures |
| `src/runtime.rs:124–158,161–196`、`src/runtime/database.rs:58–83,94–130` | 运行时关闭后才回收 SQLite 线程。数据库出队时再次检查准入 | 外部线程、业务提交点和执行租约归应用 |
| `src/runtime/diagnostics.rs:12–74,104–145` | 异常与服务退出分开记录。回调使用 `try_lock`，采样时形成 CLI 输出 | 框架提供关联字段，应用选择脱敏、存储和展示方式 |

## P0-1 · 常驻服务监督

### 问题

[部署驱动](../src/vertx/lifecycle.rs)在 `start` 返回成功且准入仍开放时进入 Running，随后等待停止信号。[普通任务](../src/context/spawn.rs)把业务返回值作为输出交给等待者。[JoinHandle](../src/task.rs) 被丢弃只会分离等待者。任务提前返回后，部署仍可能留在管理列表里。`wait_stopped()` 等待的是清理完成。

下游的 `ready.send(ServiceTask::new(task))` 只证明句柄已交接。调度器此前已登记邮箱，但心跳的首次数据库写入、依赖探测都可能尚未完成。第一个服务在第三个服务启动期间退出，现有 `services()` 要等全部部署成功才会轮询它的结果。如果后续启动一直挂起，前一个退出可能一直无人处理。

### 方案

用两个独立维度表达状态。部署成功仍以 `start` 成功为准。仅显式登记了关键任务的部署提供服务状态。

```text
部署   Queued → Starting → Running → Stopping → Stopped

服务   Waiting ── 全部关键任务确认且部署成功 ──→ Ready
       Waiting / Ready ── 任务意外退出 ──→ Failed → 通知应用
       Waiting / Ready ── 有序停止 ──────→ Stopping → Stopped
```

- 在部署的 `start` 阶段开放 `ctx.spawn_critical(task_name, |ready| async move { ... })`，返回现有 `AbortHandle`。关键任务只接受 `Future<Output = vertx_rs::Result<()>>`。EventLoop 支持 `!Send`，Worker 要求 `Send`。普通 `spawn`、实例任务、blocking 和逐条消息处理保持原语义。
- 通过一次性 `ready.mark_ready()` 由业务声明初始化完成。调度器可在确认邮箱可用时调用，心跳可在第一次成功写入后调用。每个关键任务只能确认一次。启动返回后封闭登记，全部已确认且仍存活才进入 Ready。提前确认先保存，不能提前向外宣布就绪。
- 用 `Deployment::service_status()` 返回可选的状态快照。没有关键任务时返回 `None`，两个服务等待操作都明确拒绝，避免永久等待。保留 `vertx.deployments()` 当前的部署查询语义，Failed 部署仍可取得句柄并停止。
- `wait_service_ready().await` 等待当前可用，已有故障或停止则立即返回原因。`wait_service_exit().await` 等待首个异常退出或有序停止的最终结果。两个等待均可取消、可重复，拒绝会等待自身的调用。晚到观察者能读到已发生的退出。首次就绪后退出，后续查询不得回报旧的 Ready。退出结果包含部署 ID、部署名、ContextId、TaskId、任务名和原因。有序停止是部署级结论，可不指定单个任务。
- 关键任务在部署启动成功前失败，唤醒仍在等待的启动过程，按启动失败回滚。让 [try_mark_running](../src/scope.rs) 同时检查已提交的首个故障，堵住启动结果和故障同时到达时误报成功的窗口。部署成功后失败则记录 Failed 并通知应用，不自动关停、重试或重启。Ready 只说明任务已确认且未退出，不探测卡死、依赖降级或业务进度。
- 任务存活且仍持有就绪凭据时保持等待，快照列出未确认的任务。应用可用 `tokio::time::timeout` 决定等待预算。等待超时不隐式取消部署。任务还在运行时丢弃凭据，立即报告 `ReadinessAbandoned`。同次轮询直接返回或 panic，保留实际退出原因。
- 内部按部署保存一份有界状态，使用已有的 `watch` 方式通知。记录首个故障及各登记任务的就绪和结束标记，空间随启动时的关键任务数变化，不保留事件历史、Future 或 Context 强引用。状态更新与停止判定在同一同步边界排序，解锁后通知，防止旧 Ready 覆盖 Failed。

**退出契约**

| 实际完成结果 | 应用观察到的原因 | 处理边界 |
|---|---|---|
| 运行中返回 `Ok(())` | `UnexpectedReturn` | 常驻任务提前结束，普通任务仍是成功 |
| 任务返回 `Err(e)` | `Failed(e)` | 保留原 `VertxError` 与分类，外部业务错误由应用在边界映射一次 |
| poll 或析构 panic | `Panicked` | 关联异常报告，清理时 panic 也需可见 |
| 未停止时主动 abort | `Cancelled` | 与作用域停止分开 |
| 任务丢弃凭据并继续运行 | `ReadinessAbandoned` | 无须等待应用的超时预算耗尽 |
| 执行器未交付结果 | `ExecutorFailed` | 与业务失败分开。`WouldDeadlock` 是观察者调用错误，不记作任务退出 |
| 作用域先停止，任务协作结束或随后被框架中止 | `Stopped` | 两种情况都归为有序停止。已确定的故障不能被停止覆盖，真实错误和 panic 仍需保留 |

关键任务默认采用 [run_until_stopping](../src/context/public.rs) 的停止优先语义，停止时取消未完成的关键循环。只对已实际发生的结果分类，不能推断未被轮询的分支结果。正常停止等关键任务析构完再发布 `Stopped`，完整的部署清理仍等 `wait_stopped()`。

**具名调用示意**　完整可运行版本见[多服务示例](../examples/service_group.rs)。

```rust
let scheduler = vertx.deployer().name("scheduler").start(async move |ctx| {
    let wake = ctx.vertx().event_bus().subscribe_with_capacity(&WAKE, 128)?;
    ctx.spawn_critical("scan", move |ready| async move {
        ready.mark_ready()?;
        schedule(host, wake).await.map_err(application_error)
    })?;
    Ok(())
}).await?;

scheduler.wait_service_ready().await?;
let exit = scheduler.wait_service_exit().await?;
```

示例中的 `application_error` 代表应用的错误转换函数。下游现有 `src/runtime/lifecycle.rs:10–12` 会把 anyhow 错误格式化为 `VertxError::Other`，具体业务分类需在转换前处理。框架无法从字符串还原原始类型。

多个服务可以把各自的“部署 → 等就绪 → 等退出”放进同一个 `FuturesUnordered`，每项携带服务身份。应用只需将集合的 `next()` 与系统信号、数据库退出组合。若业务要求顺序启动，等待下一个部署或就绪的同时继续轮询已启动服务的退出。无须新增框架级信号处理器、重启器或任务集合。

**收益**　下游可删除 `ServiceTask`、传递句柄的 `oneshot` 和手写的多层结果拆解。故障在发生时保留，不依赖应用当时是否正在等待。

**风险**　普通有限任务误登记会触发误报。任务长期持有凭据却不确认时，应用需要设置等待超时。服务失败后其他任务仍可能处理工作，应用必须决定何时停止准入。首版只支持固定的关键任务集合，动态阶段任务继续由应用管理。

**验收**

- [x] 框架内示例展示部署已成功但服务未就绪、全部任务就绪、退出后仍能查询并停止。普通部署无额外就绪门槛。
- [x] 覆盖首次 poll 前取消、就绪前退出、就绪后立即退出、两个任务同时出错、先停止后取消、错误与析构 panic 并存。首因稳定，重复等待一致。
- [x] EventLoop 本地状态和 Worker 分别验证。关闭诊断、丢弃观察 Future、观察者稍后订阅均不丢失退出结果。普通任务的业务错误不改变服务状态。

## P0-2 · 生命周期与资源归属

### 问题与保留项

已有 [WorkScope](../src/scope.rs) 协调准入、停止和资源登记，[清理流程](../src/vertx/lifecycle.rs) 等待任务、blocking 与子部署。与[批量回滚](../src/deployment_group.rs)相比，[子部署汇总](../src/vertx/lifecycle.rs) 只收集错误值，[根部署汇总](../src/vertx/shutdown.rs) 也直接推入错误。多个部署返回相同错误时，调用方未必能判断谁清理失败。

新增监督时最大的风险是把任务返回、任务析构、部署停止和实例关闭当作同一个完成点。

| 资源 | 当前归属和释放 | 实施要求 |
|---|---|---|
| `ctx.spawn`、`ctx.handle().spawn` | 沿用原作用域。丢弃 JoinHandle 不取消 | 关键任务登记和普通任务共用准入，禁止额外启动一个可能先被取消的观察任务 |
| [vertx.spawn 和 new_context](../src/vertx/services.rs) | 归实例，部署停止后可继续 | 禁止靠调用栈猜父部署。部署关键任务不能逃逸到实例 |
| [Deployment](../src/deployment.rs) 和子部署 | 丢弃已交付句柄不停止。[未交付的部署](../src/vertx/submission.rs) 取消等待会发起停止 | 保持 `begin_stop`、`stop`、`wait_stopped` 的发起与观察区别。等待者取消不撤销清理 |
| [Subscription](../src/eventbus/consumer.rs) 和 [Receiver](../src/eventbus/receiver.rs) | 丢弃前者仍消费，丢弃后者退订。注销路由与等待在途回调结束是两件事 | 关键任务持有的 Receiver 随任务释放。作用域登记的回调订阅仍由显式注销或部署停止回收 |
| [blocking](../src/context/blocking.rs) | 排队可标记取消，已开始无法抢占，丢弃等待者不会中断闭包 | 排队取消可能要等出队才释放捕获值。运行中的许可和租约必须随闭包存活。停止清理阶段的 blocking 单独等待 |
| 应用线程和外部资源 | SQLite、遥测线程和业务租约由下游持有 | 框架只承诺自身工作收尾。应用在 `runtime.run` 返回后清理外部资源 |

### 方案

1. 复用已有 TaskId，在 [任务登记](../src/scope.rs) 时关联可选监督记录。提交被拒撤销登记，先停止后补挂 AbortHandle 走已有的补偿逻辑。关键任务只在作用域处于 Starting 且注册者为该部署启动驱动时准入。
2. 在 [ContextFuture](../src/context/future.rs) 记录候选结果，在用户 Future 析构后确定最终结果。核对 [Worker 完成路径](../src/worker_pool/task.rs) 和 EventLoop 本地提交路径。覆盖未首次 poll、投递失败、执行器丢失和 Drop panic。完成通知不能早于用户状态析构，也不能等到整个部署清理后才报告故障。
3. 在同一同步边界记录任务退出和作用域停止的先后，不能等观察者读取时才用 `is_stopping()` 倒推。开始停止时封闭准入，锁外取消、注销资源、唤醒观察者。保留现有排空宽限期、超时 abort、等待 blocking、清理子部署、执行 stop、析构、等待清理作业和最终通知的约束。构造或 start panic 继续跳过用户 stop。
4. 区分回滚范围。[批量部署](../src/vertx/deploy.rs) 负责本批回滚。下游顺序启动三个独立根部署，后一个失败时，应用闭包返回错误，[runtime.run](../src/vertx.rs) 随后关闭整个实例并等待清理，最后才返回给宿主。若宿主必须继续工作，应用保留本次成功句柄，先全部 `begin_stop` 再逐个等待。暂不新增跨服务事务。
5. 服务首因、启动错误、清理结果分别保存。启动失败与回滚失败沿用现有聚合错误。汇总子部署、根部署与批量成员的清理错误时，在仍持有作用域 ID 的地方复用 [DeploymentCleanupFailed](../src/error.rs)，每个失败节点只包一层。运行期故障由服务等待接口返回，`stop()` 只报告清理结果，避免应用带着首因退出时再次合并同一故障。关闭成功以[执行器完成 join](../src/vertx/shutdown.rs) 为准。

**收益**　故障可以尽早处理，资源是否释放仍有可靠的等待点。既有普通任务和回调订阅的所有权不变。

**风险**　锁内唤醒可能重入注册表。先报告成功再发生析构 panic 会让不同观察者看到冲突结果。同步代码不返回时无法承诺固定时间内完成关闭。

**验收**

- [x] 用屏障或通道控制“登记与停止”“任务结束与停止”“回滚与实例关闭”交错顺序。同一部署只执行一次 stop，所有外部等待者得到相同清理结果，自等待无副作用。
- [x] 让两个子部署或两个根部署返回相同清理错误，逐项核对 ID、原始原因与包装层数。验证启动失败同时伴随子部署或 stop 失败时保留各自错误和 ID。中断启动等待后可从观察点确认资源已释放。
- [x] 分别验证主动退订、作用域停止、持有旧 Receiver 或 SendPermit 时的资源释放。旧许可不可投递给同名新订阅，清理后相关任务、路由和作业计数回到基线。
- [x] 阻塞作业区分排队取消与已运行，取消等待者后许可不提前归还。用析构标记验证终态通知顺序，不能只看快照计数。

## P1-4 · 具名闭包与部署入口

**问题**　[部署入口](../src/vertx/deploy.rs)把七个方法同时提供给 Vertx 和两类 Context。对象可重写 `name()`，两个闭包却固定叫 `event_loop_initializer` 和 `worker_initializer`。下游 `src/runtime/lifecycle.rs:69–111` 为三个服务共用一个类型，除了命名，还要保存 Host、传递句柄和选择循环。只给闭包加名字无法独立解决监督问题。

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

**收益**　下游可在同一处写出服务名、登记关键任务和注册邮箱。需要自定义异步 stop 的服务继续实现 Verticle。

**风险**　无配置闭包会多写一层。实施时并排检查最短示例、具名服务和批量部署的调用点，避免把复杂度转嫁给常用路径。显式名称绕过 `name()` 必须写进契约。

**验收**

- [x] 同一套配置用于实例、父 Context、两种执行器。动态名称离开原作用域后仍可读，重名可按 ID 区分。验证显式覆盖、默认名、空白拒绝和批量回滚。
- [x] 编译用例证明 EventLoop 支持本地状态，Worker 拒绝跨 await 持有 `!Send`。跨线程等待不改变父子归属。
- [x] 同步更新仓库内调用点、Rustdoc、示例及主题文档。旧入口不留兼容层。具名常驻服务示例不需要自定义 Verticle 或转交 JoinHandle 的通道。

## P1-5 · 结构化异常与诊断

**问题**　[异常分派](../src/context/exception_handler.rs) 内部拿得到来源、Context、部署和当前任务 ID，自定义回调只收到 `&VertxError`。[ExecutionInfo](../src/execution_info.rs) 没有 TaskId 和服务名。下游在 `start` 里捕获执行信息，另从任务句柄取 ID。启动时的物理线程不能代表后续 blocking 或 Worker 的实际出错位置。任务 panic 同时能被异常回调和等待者观察到，直接相加会重复计数。

**方案**

1. 将实例和 Context 异常回调统一改成借用的 `&ExceptionEvent<'_>`。包含实例 ID、可选部署 ID 与名称、ContextId、可选 TaskId 与任务名、来源、实际执行位置、错误引用。来源基于已有 `ErrorSource`，用 `ErrorPhase` 区分构造、启动、调用、轮询、停止和析构。没有任务身份时留空，禁止拿启动任务的 ID 补位。
2. 在失败现场一次性取到身份，供异常回调、默认日志和服务退出报告共用。长期保存的退出结果只持必要的自有字段。默认日志用来源、阶段和 `error.kind()`，不默认输出原始 panic 文本、业务错误详情、消息体和 headers。原始错误仍可从受控的返回值或借用回调读取。
3. 保留 Context 优先、实例兜底、缺省日志和回调 panic 隔离。用户回调在锁外同步执行，禁止等待队列或进行 I/O。采样、日志格式和指标转换留给 diagnostics，CLI 字段留给应用。监督状态独立于诊断开关，不通过快照轮询发现故障。
4. 分开统计框架异常与关键任务退出。一次 panic 可以产生一条异常和一个退出结论，二者共享任务身份。不得把同一错误经 Join、启动回滚和 stop 再次当成新异常。独立发生的析构或清理错误单独保留。指标仅用有限类别作标签，ID 和自由命名放在事件详情里。

| 场景 | 直接结果 | 是否触发框架异常 | 是否改变服务状态 |
|---|---|---|---|
| 普通任务返回业务 Err | 等待者收到 `Ok(Err(e))` | 否 | 否 |
| 关键任务提前成功或返回业务 Err | 服务退出原因 | 否 | 是 |
| 关键任务 panic | 服务退出原因和异常记录 | 一次 | 是 |
| 发送拒绝、请求超时、业务拒绝回复 | 操作返回错误 | 否 | 只有关键循环决定退出才改变 |
| 单条消息处理失败或 panic | 保持现有单条隔离 | 是 | 默认不影响 |
| 正常停止与预期取消 | 对应的停止或取消结果 | 否 | 进入有序停止 |
| 生命周期失败 | 部署或清理错误 | 按原始故障报告 | 不伪造关键任务退出 |

**收益**　应用无需保存启动时的执行快照来还原异常现场。框架不需要依赖下游 telemetry、JSON 或业务错误库。

**风险**　同步回调可能拖慢执行线程。跨线程复制错误可能延长业务数据寿命。默认日志脱敏不涵盖应用自己的日志或 Rust 进程 panic hook。

**验收**

- [x] 验证普通任务、关键任务、blocking、消息、启动和停止阶段的身份与来源。两个同名部署出错仍可区分，blocking 的物理线程标记正确。
- [x] 同一次关键任务 panic 在异常通道只报告一次，退出结果可关联。业务错误不抬高框架异常计数。独立清理错误既不被覆盖，也不重复上报。
- [x] 关闭诊断后仍能观察故障。回调重入、替换、panic 不阻塞清理。用带敏感样例文本的错误检查框架默认日志和快照。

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
| 必须等待的单播 | `send` 或先 `reserve`，只选一次订阅。会等待自身的满队列返回 `WouldDeadlock` | 用 Tokio 截止时间限制等待。丢弃许可归还槽位，原路由关闭后旧许可失败。需要保留正文供重试时先预留再构造 |
| 等待回复 | 发送方先限制并发，按总截止时间把剩余预算传给请求 | 等待额度和发送不能各用一次完整超时。取消后释放调用方额度，服务端可用 `ReplySender::closed()` 提前退出。服务端并发另行限制 |
| 异步任务或 blocking | 上游用 `try_acquire_owned` 拒绝，或在有界来源上用 `acquire_owned` 等待，同时监听停止信号 | 未提交就取消直接退出。许可随实际任务释放。排队 abort 不保证立即释放，运行中的 blocking 不可抢占。释放后允许新工作，停止后不得重新准入 |

首版**不新增通用作业池、分组调度器或全局 spawn 限额**。先提供一个可运行的分组许可示例，展示限额、停止、超时和等待者取消。使用 [已有队列和 blocking 指标](../src/diagnostics/snapshot.rs) 区分积压位置。`waiting_replies` 通过析构守卫统计已成功入队且仍在等待回复的调用方，不等同于仍在执行的服务端工作。

只有多个使用方重复实现同一套“按组准入、等待上限、停止唤醒、取消后准确归还和按组观测”，且示例无法解决实际误用，再评估受管作业限制。若需求是严格保留线程，应另行评估执行隔离，信号量本身无法保证。

**收益**　调用方能按消息重要性选择拒绝或等待，并正确估算队列外的占用。保留现有同步提交的简单路径。

**风险**　在任务内部等许可仍可能堆积。持有许可再递归等待同组资源会造成死锁。超时后盲目重试可能重复业务写入。全局硬上限可能挡住停止和清理所必需的工作。

**验收**

- [x] 框架内用容量 1 的邮箱验证立即拒绝、等待、超时、丢弃许可和重新准入。分别断言排队、预留、等待数，停止后不遗留等待者。
- [x] 用受控闭包验证等待者先退出时作业仍占许可，作业结束才允许下一项。显式取消排队作业后不执行业务闭包，最终归还许可。
- [x] 区分请求在入队前和入队后超时。取消请求不改变已经提交的业务事实，迟到回复不影响下一条请求。文档说明额度等待和请求共用一个截止时间。

## 实施与交付清单

以下步骤分批提交。跨模块验证覆盖框架及仓库内适配器。

| 步骤 | 主要落点 | 交付条件 |
|---|---|---|
| 1 | `scope.rs`、`context/future.rs`、`vertx/lifecycle.rs`、`deployment.rs` | 用现有任务完成与清理路径建立 P0-2 契约，优先复用已有回归，按缺口补断言 |
| 2 | `context/critical.rs`、`deployment/service.rs`、`deployment.rs` | 完成 P0-1 的状态、等待和退出分类。改写 [supervisor 示例](../examples/supervisor.rs)，展示业务事件循环和外层故障观察 |
| 3 | `context/exception_handler.rs`、`vertx/lifecycle.rs`、`diagnostics/` | 完成 P1-5 的关联字段、错误边界和脱敏，监督不依赖采样 |
| 4 | `vertx/deploy.rs`、`vertx/submission.rs`、`verticle.rs` | 完成 P1-4 的具名调用与入口收敛，更新本仓库示例、公开导出和文档 |
| 5 | `eventbus/`、`context/blocking.rs`、`examples/` | 完成 P1-6 的边界说明、示例和必要的计数补缺，记录是否满足新增限流能力的条件 |

每步按对应章节验收。涉及实现时遵循 [测试指南](../docs/testing.md) 和 [仓库验证约定](../AGENTS.md)，运行框架自身相关用例、编译检查、文档测试、Clippy、格式和受影响示例。本次仅修改 vertx-rs，未修改或运行 agent-cluster。

## 验收入口

| 关注点 | 可复核的代码 |
|---|---|
| 关键任务、启动回滚、异常关联 | [监督测试](../tests/service_supervision.rs)、[常驻服务](../examples/supervisor.rs)、[多服务](../examples/service_group.rs) |
| 同名部署、父子归属、清理错误 | [部署管理](../tests/integration/deployment_management.rs)、[部署树](../tests/integration/deployment_tree.rs)、[并发关闭](../tests/integration/shutdown.rs) |
| 错误边界和日志脱敏 | [异常测试](../tests/integration/errors.rs)、[日志传播](../src/deployment/tests/tracing_propagation.rs) |
| 限额、取消和超时 | [分组许可示例](../examples/admission_limits.rs)、[阻塞作业](../tests/integration/blocking.rs)、[请求等待](../tests/integration/typed_request.rs) |

工作区通过 394 项测试、43 项文档测试和 39 个示例。构建、Clippy、格式、公开文档和差异检查通过。macOS 链接集成测试时提示 `__eh_frame` 超过 16 MB，可能影响异常展开性能。此次未做性能评估。
