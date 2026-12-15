# 生命周期与关闭

[返回文档索引](index.md)

```rust
use std::future::{Future, ready};
use vertx_rs::{Result, EventLoopContext, StopContext};

pub trait Verticle: 'static {
    fn name(&self) -> &str {
        std::any::type_name::<Self>()
    }
    fn start(&mut self, ctx: &EventLoopContext) -> impl Future<Output = Result<()>>;
    fn stop(&mut self, _ctx: &StopContext) -> impl Future<Output = Result<()>> {
        ready(Ok(()))
    }
}
```

```text
Starting → start 成功 → Running → 请求停止 → Stopping → Stopped
    └─ 失败或取消 ────────────────────────────┘
```

- `vertx.deploy(MyVerticle::new()).await` 把已构造的 `Send` 对象交给 EventLoop，生命周期 Future 可以是 `!Send`。对象本身含有 `Rc` 等线程私有状态时，用 `vertx.deployer().deploy_with_factory(|| MyVerticle::new()).await` 在目标线程创建它。Worker 对象及生命周期 Future 都要求 `Send`。
- 部署成功时，异步 `start` 已完成。在 `start` 里用 `on_message`、`on_request` 或 `respond` 注册的订阅已就绪。 [EventBus 消费循环](eventbus.md#消费循环)
- 丢弃已提交部署的等待 Future 会请求停止，后台销毁用户状态和注销资源。start 返回错误或被取消时仍尝试 stop。在框架调用构造闭包、name 或 start 时 panic，框架会跳过用户 stop 并继续清理。
- 生命周期隔离回调构造、每次 poll 及析构时的 panic。stop 的这些阶段都恢复清理用 Context，保留首次错误及后续清理错误。
- 从登记部署到生命周期首次轮询，提交方和执行器共同保护这条登记。提交失败、创建任务 span 时 panic 或命令在启动前被丢弃，框架会撤销登记并通知部署等待者、正在停止的父部署和已发起的实例关闭。可展开的 panic 返回 `VertxError::Panic`，若释放未启动的任务也失败，用 `LifecycleFailed` 保留两项错误。

## 常驻服务

`start` 成功后，部署可查询、可停止。常驻服务何时能接活，由任务自己确认。

```text
部署     Starting ── start 完成 ──→ Running ── begin_stop ──→ Stopping → Stopped
关键任务 Waiting  ── 全部确认且启动成功 ──→ Ready ── 停止 ──→ Stopping → Stopped
          └──────────── 首个故障 ──────────┴──────────────→ Failed
```

| 操作 | 行为 |
|---|---|
| `ctx.spawn_critical("scan", \|ready\| async move { … })?` | 仅部署的启动任务可登记。返回 `AbortHandle`，丢弃句柄不影响监督。EventLoop 可持有 `!Send`，Worker 需要 `Send` |
| `ready.mark_ready()?` | 业务初始化完成后消费一次凭据。仍持有凭据时保持等待，丢弃后若任务仍在运行立即报告 `ReadinessAbandoned` |
| `deployment.service_status()` | 返回 `Option<ServiceStatus>`。`Waiting` 列出未确认的任务 ID。普通部署返回 `None`，两种等待都返回 `NotSupervised` |
| `wait_service_ready().await` | 等待当前就绪。已失败时返回 `ServiceFailed`，正在停止或已正常停止时返回 `DeploymentUnavailable`。用 Tokio timeout 限制等待时间 |
| `wait_service_exit().await` | 返回保存的首个故障，或所有关键任务析构后的 `Stopped`。有序停止没有单个故障任务 ID |
| `stop().await` / `wait_stopped().await` | 前者发起停止并等待，后者只等部署完整清理。运行期故障保留在监督结果里 |

两个服务等待都能重复或取消。取消等待不停止部署。部署内部及其直接子部署等待自身或父部署时返回 `WouldDeadlock`。就绪表示所有关键任务已确认且未退出，无法检测卡死。

关键任务返回 `Result<()>`。提前成功映射为 `UnexpectedReturn`，业务错误为 `Failed(error)`，panic 为 `Panicked`，主动中止为 `Cancelled`，执行器未交付结果为 `ExecutorFailed`。停止优先，框架取消尚未完成的任务。故障一旦记录就不会被后续停止覆盖。需要自己处理停止信号或正常结束的有限任务用 `ctx.spawn`。

启动中的故障会打断等待并回滚，清理错误随启动错误返回。运行期故障只通知观察者，管理列表仍保留部署，其他任务和路由可能继续运行。应用决定是否停止、重试或退出。参见[单服务](../examples/supervisor.rs)和[并发观察多个服务](../examples/service_group.rs)。

## 查询和停止部署

| API | 返回值 |
|---|---|
| `vertx.deployments()` | 按 ID 升序列出已启动的根部署和子部署，进入停止流程后立即从结果中移除 |
| `vertx.deployment(id)` | 同一范围内返回 `Option<Deployment>`，可以直接调用 `stop().await` |
| `deployment.name()` | 启动前保存的名称，停止后仍可读 |

`vertx.deployer().name("scheduler").start(init)` 在提交前保存自定义名称。显式名称优先，跳过对象的 `name()`，纯空白名会被拒绝。批量共用展示名，定位部署用 ID。`ctx.deployer()` 创建时捕获父部署，首次轮询才提交，父部署已停止则拒绝。普通和 Worker Verticle 可重写 `fn name(&self) -> &str`，默认是 Rust 类型名。框架在目标 Context 构造完成后、调用 `start` 前取一次名称。两个启动闭包默认分别叫 `event_loop_initializer` 和 `worker_initializer`。

查询不依赖诊断开关，也不会阻止并发停止。观察启动、清理进度用[诊断快照](diagnostics.md)。[部署管理示例](../examples/deployment_management.rs)展示按 ID 停止父部署和等待子部署清理。

部署注册表锁中毒后，两个查询入口保留原返回类型。框架逐个检查部署的运行状态，跳过无法确认、启动中或停止中的部署。新部署返回 `LockPoisoned { component: "deployments" }`。已有句柄仍可请求停止。实例关闭时会在 `CleanupFailed` 中报告注册表故障，重复等待得到相同结果。

### 部署登记的交接

| 阶段 | 由谁负责 | 失败时的处理 |
|---|---|---|
| 选择执行器、提交单个或多个成员 | [deploy](../src/vertx/deploy.rs) | 批量部署失败时，停止已启动成员并收集回滚错误 |
| 登记后到驱动首次轮询前 | [submission](../src/vertx/submission.rs) | 任务提交被拒、延迟创建失败或命令被丢弃时，撤销登记并通知等待者 |
| 驱动首次轮询起 | [lifecycle](../src/vertx/lifecycle.rs) | 按构造、启动、停止和析构各阶段的规则清理 |

驱动首次轮询时通过 `Submission::start` 取走启动通知的发送端，接管清理责任。提交失败也需要先取走同一个发送端，因此只有一方执行清理。取走后立即释放锁，再注销和通知。

## 父子部署

一个根部署可以启动多个直接子部署，当前深度上限为一层。所有部署入口都遵守同一规则。 [与 Vert.x 5 的对照](scope.md#父子部署对照)

```text
根部署
├─ 子部署 A
└─ 子部署 B
```

| 调用者 | 结果 |
|---|---|
| 任意位置的 `Vertx`，或实例级 Context | 在目标实例创建根部署 |
| 根部署的 `EventLoopContext` / `WorkerContext` | 创建直接子部署 |
| 子部署的 Context | 返回 `DeploymentDepthExceeded` |

调用时记录归属，首次 poll 才校验、登记和派发。把 Future 移到外部等待仍按原归属处理。原部署已结束时返回 `DeploymentUnavailable`。批量部署把拒绝原因放在 `BatchDeploymentFailed.cause` 中，因深度限制被拒绝时回滚列表为空。 [父子部署示例](examples.md#nested_deployment-父子部署)

## 部署组

| 入口 | 参数 | 执行位置 |
| --- | --- | --- |
| `deploy(verticle)` | 一个已构造的 `Send` 对象 | EventLoop |
| `deployer().deploy_with_factory(factory)` | 构造一个对象的闭包 | EventLoop |
| `deployer().start(start)` | 仅初始化，异步闭包借用 `EventLoopContext`，Future 允许 `!Send` | EventLoop |
| `deployer().start_worker(start)` | 仅初始化，闭包取得 `WorkerContext`，闭包与 Future 均需 `Send` | Worker |
| `deploy_worker(verticle)` | 一个已构造的 Worker 对象 | Worker |
| `deployer().deploy_many(count, factory)` / `deployer().deploy_workers(count, factory)` | 成员数及接收序号的构造闭包 | EventLoop / Worker |

批量部署从序号 0 开始，等前一个成员启动成功后再构造下一个。共享配置可由闭包捕获。成员数为 0 时返回 `InvalidOptions`。
单次部署返回 `Deployment`。`deployer().start(async |ctx| { ... })` 支持只需初始化的普通服务。批量入口返回 `DeploymentGroup`，支持 `len()`、`iter()`、`members()` 和按值或引用迭代。`ctx.deployment()` 可取得当前部署。

- `group.begin_stop()` 立即通知所有成员。`group.stop().await` 在首次轮询发起并等待整组清理。`wait_stopped()` 独立观察结果。成员或其直接子部署等待整组会返回 `WouldDeadlock`。
- 批量部署中任一成员提交或启动失败都会等待回滚，即使只部署一个成员，`BatchDeploymentFailed` 保留启动错误和回滚错误。停止单成员组时直接返回该成员的清理错误，停止多成员组时用 `CleanupFailed` 汇总清理错误。两个汇总入口都按启动顺序用 `DeploymentCleanupFailed` 携带成员 ID 和原始错误。取消启动等待会发出停止请求，由各自作用域继续清理。

[成功批量部署](examples.md#pipeline配置多实例与背压) · [批量启动失败](examples.md#deployment_rollback失败实例也需要清理)

## 受管任务

```text
ctx.spawn(future)  → Result<JoinHandle<T>, VertxError>   提交
handle.await       → Result<T, JoinError>                运行
T                  → 可为业务自己的 Result               业务
```

- `ctx.spawn` 绑定当前 Context，`vertx.spawn` 独立于部署。`ctx.handle()` 或受管回调内的 `ContextHandle::try_current()?` 返回可跨线程提交任务的 `ContextHandle`。`context_handle.wait_for_stop_signal()` 等待所属作用域发出停止信号，`run_until_stopping(future)` 在停止与操作同轮完成时优先停止。
- `JoinHandle::abort` 和可克隆的 `abort_handle()` 请求取消。正在执行的 poll 若返回结果，就保留该结果。取消生效得到 `JoinError::Cancelled`。用户 Future 析构后才发布结果。丢弃句柄会分离等待者。
- 任务输出按原类型交给等待者，分离的后台任务自行记录业务错误。框架捕获的异常见[异常路由](diagnostics.md#异常路由)。
- `spawn_blocking` 立即提交，默认允许并行。`spawn_ordered_blocking` 在同一 Context 内按提交顺序执行。见[阻塞工作](timers-and-config.md#阻塞工作)。

有序 blocking 队列中毒后，已运行的作业继续执行。框架在原 Context 释放排队作业的闭包并通知等待者，句柄返回 `JoinError::Executor`。同一队列的新提交返回 `LockPoisoned`，所属部署停止或实例关闭时也会报告该故障。

## 丢弃句柄时会发生什么

| 丢弃的对象 | Drop 的效果 | 主动结束或确认清理 |
|---|---|---|
| `VertxRuntime` | 发起关闭，析构期间不等待线程退出 | 丢弃前用 `close().await` 或 `run(...).await` |
| `Vertx` | 释放这份实例句柄，运行时由应用持有 | 用 `runtime.close().await` |
| `ContextHandle` | 释放这份句柄，已提交的任务继续受原作用域管理 | 等待任务的 `JoinHandle`，或停止所属部署、关闭实例 |
| `Deployment` / `DeploymentGroup` | 部署由所属作用域继续管理 | `stop().await` |
| `Subscription` | 路由继续接收消息，所属作用域停止时自动注销 | `unsubscribe().await` |
| `JoinHandle` | 任务继续运行，调用方放弃结果 | 用 `abort()` 请求取消，再等待句柄 |
| `TcpServer` | 服务继续接收连接 | `close(grace).await` |
| `Receiver` 或其消息流 | 注销消费者并丢弃缓冲消息 | 转成流前可调用 `close()` |
| `SendPermit` | 归还预留的队列空位 | `send` 或 `send_with_options` 消耗许可 |
| `TcpListener` | 注销本次监听，最后一个登记退出后释放端口 | 丢弃监听器 |
| `ReplySender` | 未回复就丢弃时关闭回复通道，仍在等回复的调用方收到 `ReplyClosed` | 用 `send` 或 `fail` 完成请求 |
| `ConsumerBuilder` | 仅丢弃配置，尚未注册路由或启动任务 | 在创建它的 Context 上调用 `register`、`respond` 或对应的 `_local` 方法激活 |

例如 `event_bus.respond(&PING, |_| async { "pong" })?;` 可以直接丢弃返回的 `Subscription`。手动接收时必须保留 `Receiver`，通常将它移入 `ctx.spawn` 的消费循环。

## 停止部署

| 对象 | 立即发起 | 首次 poll 发起并等待 | 只等待结果 |
|---|---|---|---|
| 部署或组 | `begin_stop()` | `stop()` | `wait_stopped()` |
| 订阅 | `begin_unsubscribe()` | `unsubscribe()` | `wait_closed()` |
| TCP 服务 | `begin_close(grace)` | `close(grace)` | `wait_closed()` |
| 运行时 | `begin_close()` | `close()` | `wait_closed()` |
| 运行时指定排空 | `begin_close_with_drain(...)` | `close_with_drain(...)` | `wait_closed()` |

禁用的 `select!` 分支和从未轮询的关闭 Future 都不会发起清理。等待操作先检查自等待，拒绝时返回 `WouldDeadlock`。内部任务可用同步请求后返回。已发起的清理不受等待者超时或取消影响，稍后仍可观察最终结果。

1. [工作作用域](../src/scope.rs)停止接收新任务和资源，向子部署发停止信号。取出[订阅与监听登记](../src/scope/resources.rs)，在锁外逐项注销。
2. 让受管任务在 `ShutdownOptions::task_drain_timeout()` 内协作退出，再中止剩余异步任务，等待用户 Future 析构。默认 500 毫秒，设为零会立即发出中止请求。
3. 等待子部署清理和已开始的 blocking，执行用户 stop。`StopContext` 提供身份与同步清理工作的提交入口。
4. 析构 Verticle，等待 stop 期间提交的 blocking，移除部署记录并发布结果。

中止只能在执行器取得控制权后生效，已开始的 blocking 会自然结束。丢弃 `TcpListener` 会注销监听。最后一个登记退出时释放端口。
已接收的 socket 由调用者持有，可交给受管任务随任务清理。
子部署在开始派发前登记，父部署的失败或取消也会等待尚在启动的子部署。子部署在自己的 Context 上报告清理错误，父部署汇总时不重复调用异常回调。 [父子部署示例](examples.md#nested_deployment-父子部署)

汇总部署清理错误时，父部署、实例和批量操作用 `DeploymentCleanupFailed` 保留每一层的部署 ID。单独等待本部署仍返回本身的原始错误。父级汇总不重复报告已处理的子部署异常。

## 关闭实例与服务

- `TcpServer::close(grace)` 在首次 poll 时通知服务停止接收、排空连接，返回完成 Future。服务可以在所属 Context 中发起关闭。首个有效请求确定期限，零宽限期会立即请求中止剩余连接。
- 连接处理器可用 `connection.wait_for_stop_signal()` 等待服务排空信号，并继续使用该连接完成在途工作。
- `TcpServer::wait_closed()` 观察同一份清理结果，也能读取终止接收引发的清理结果。到截止时间时若服务仍未清理，框架请求中止，等监听登记和连接都清理后返回 `TcpDrainTimeout`。终止接收错误和排空超时并存时，终止接收错误作为主因。
- 服务所属 Context 可以调用 `begin_close(grace)` 发起排空。该 Context 中等待 `close(grace)` 或 `wait_closed()` 返回 `WouldDeadlock`。
- `runtime.close_with_drain(&services, grace)` 在首次 poll 时发起指定服务的排空，之后关闭实例。传入同一实例的 `TcpServer` 句柄，重复句柄按同一个服务处理。空列表直接走普通关闭，忽略 `grace`。非空列表在校验服务归属后，零期限也走普通关闭。参数校验失败时，实例保持运行，错误由返回的 Future 报告。
- [实例进入排空阶段](../src/scope/admission.rs)后，选中的服务停止接收连接。在途请求可继续用 EventBus、派发任务和执行 blocking。新部署及监听返回 `VertxDraining`。其他服务在正式关闭时停止。已单独发起排空的服务取两者中较早的截止点。启动排空时以标准单调时钟计算截止点，由所属 EventLoop 驱动定时。实例汇总每个选中服务的最终结果。
- `runtime.close()` 在首次 poll 时发起普通关闭。首个有效请求选定方式和参数，后续调用观察同一个结果。`CleanupFailed` 汇总服务、根部署及线程回收中的失败。
- `VertxRuntime::wait_closed()` 可在关闭发起前开始等待。部署和业务任务清理后，框架启动单线程内部池回收 Worker，EventLoop 在等待期间继续驱动 I/O。Worker、内部清理池、EventLoop 和已启用的阻塞检查线程都完成 join 后，关闭 Future 才返回成功。
- 实例级任务也使用 `ShutdownOptions::task_drain_timeout()`。调用方可用 `tokio::time::timeout` 限制单次等待。超时或丢弃 Future 后，清理继续。 [默认值与配置](timers-and-config.md#关闭选项)
- 在本实例的受管执行、EventLoop、Worker 或阻塞检查线程上轮询 `close()`、`wait_closed()` 或 `close_with_drain()` 会返回 `WouldDeadlock`。即使逻辑 Context 已退出，丢弃结果的析构函数仍可能运行在待回收的 Worker 上。首次轮询遭拒时不会发起关闭，可用 `begin_close()` 发出请求并由外部等待。
- `is_work_admission_closed()` 在正式关闭准入时变为 `true`。排空阶段可从诊断中读取 `CloseStage::Draining`。

### 应用所有权和停止信号

`VertxRuntime` 由应用持有。`runtime.vertx()` 借出可克隆的实例句柄。应用需要结束时，可以等待业务提供的 `oneshot` 或外部退出信号。

`runtime.run(async |vertx| { ... })` 独占借用运行时。应用成功或失败都会等待普通关闭。业务和关闭都失败时，`LifecycleFailed` 保留两者。应用 panic 时先等待关闭再继续展开。取消已轮询的 `run` 会请求关闭，应用仍可等待 `runtime.wait_closed()` 确认回收。未轮询的 `run` 无副作用。

丢弃运行时只请求关闭。要排空选定服务，使用显式关闭入口。参考[关闭示例](../examples/graceful_shutdown.rs)和[独立应用](../tests/downstream/src/main.rs)。
