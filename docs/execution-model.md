# 执行模型与 Context

[返回文档索引](index.md)

| 执行对象 | 线程保证 | 状态约束 |
|---|---|---|
| 普通 Verticle 部署后的 start、stop、析构及框架调用的构造闭包 | 部署分配的同一个 OS 线程 | 可持有 Rc/Cell/RefCell，直接传入的对象要求 Send |
| EventLoop Context 的受管任务 | await 后仍在同一 EventLoop 的 OS 线程 | 支持 !Send Future |
| Worker Context 的普通执行 | 可以换线程；同 Context 的 poll 和任务析构串行 | Send |
| spawn_blocking | 独立固定阻塞池，保留来源逻辑 Context | 闭包和结果要求 Send |
| 裸 tokio::spawn/spawn_local | 遵循 Tokio 自身规则，不继承逻辑 Context | 不受部署任务管理 |

每个 EventLoop 固定一个 OS 线程。普通 Verticle 的 Context 始终回到这条线程，包括关闭 CPU 绑定或绑定失败时。
单线程上的多个 async 任务仍会在 await 处交替执行，`RefCell` 借用不能跨 await。
跨 Verticle 的默认通信方式是 EventBus。Rust 也允许 Arc、原子变量及锁，框架不会强制禁止共享状态。

```text
Vertx
 ├─ EventLoop #0: OS T0 + current-thread runtime + LocalSet
 │    ├─ Verticle A / Context A
 │    └─ Verticle B / Context B
 ├─ EventLoop #1: OS T1 + current-thread runtime + LocalSet
 │    └─ Verticle C / Context C
 ├─ Worker pool：固定 N 个 OS 线程，Context 就绪队列串行派发 Future poll
 ├─ Blocking pools
 │    ├─ default     spawn_blocking 的目标，默认 16 条线程
 │    └─ 具名池      独立线程与容量，可按 Context 保序
 └─ EventBus：进程内共享地址路由，每个消费者一个有界队列
```

## Linux CPU 亲和性

Linux 默认启用 `CpuAffinity::Auto`。创建实例时，框架读取调用线程允许使用的逻辑 CPU，按编号升序分配。每条 EventLoop 线程在创建 Tokio runtime 之前只绑定一次。假设允许使用 CPU 1 和 3，显式创建四条 EventLoop 时分配如下。

```text
EventLoop 0 → OS 线程 A → CPU 1
EventLoop 1 → OS 线程 B → CPU 3
EventLoop 2 → OS 线程 C → CPU 1
EventLoop 3 → OS 线程 D → CPU 3
```

- 读取 CPU 集合失败时，整个实例跳过绑核。单条线程绑定失败时，仅该线程保留继承的 CPU 集合。两种情况都会记录启动告警。
- 调用线程、框架 Worker 和 blocking 线程的亲和性保持原样。Linux 新线程会继承创建者的 CPU 集合，在已绑核的 EventLoop 中自行创建线程或另一个 Runtime 时要留意这一点。
- 逻辑 CPU 可能共享物理核心。不同实例独立分配，其他进程也能使用这些 CPU。绑核不提供独占，耗时同步工作仍应移到阻塞池。
- 启动后不跟踪 CPU 热插拔或容器限制变化。通过 [诊断快照](diagnostics.md) 查看启动结果。默认线程数和开关见 [配置说明](timers-and-config.md#eventloop-线程与-cpu-绑定)。

## 业务入口和资源归属

| 入口 | 执行目标 | 归属 |
|---|---|---|
| `vertx.spawn`、`vertx.serve_tcp` | 为此次调用选择实例的 EventLoop | 实例 |
| `vertx.new_context()?` | 创建独立的 EventLoop Context，返回 `ContextHandle` | 实例 |
| `EventLoopContext::spawn` | 原 EventLoop，允许 Future 和输出为 `!Send` | 当前 Context |
| `WorkerContext::spawn` | Worker 池，Future 和输出要求 `Send` | 当前 Context |
| `ctx.handle().spawn` | 从任意线程向原 Context 提交任务，Future 和输出都要求 `Send` | 原 Context |
| `ctx.spawn_blocking` | 默认阻塞池，保留来源 ID | 当前 Context |
| `vertx.spawn_blocking` | 默认阻塞池，独立的来源 ID | 实例 |
| `ctx.blocking_executor(name)?.spawn` | 指定阻塞池，保留来源 ID | 当前 Context |

普通 Verticle 和 Worker 都能用 `ctx.event_bus()` 访问实例的[共享总线](eventbus.md)。普通 Verticle 从 `ctx.event_bus()` 取得 `EventLoopBus`，回调及 Future 可使用 `Rc`。Worker 和 `vertx.event_bus()` 返回的 `EventBus` 要求回调及 Future 实现 `Send`。通过 `ctx.vertx()` 获得实例句柄。即使从部署内调用，`vertx.spawn` 也独立于该部署。

### 复用 Context 和新建 Context

```text
ctx.handle()          → ContextHandle → 原 Context，沿用原归属
vertx.new_context()?  → ContextHandle → 新 EventLoop Context，归实例管理
```

- `ctx.handle().id() == ctx.id()`。克隆句柄保留同一 ID 和停止信号。EventLoop 回派保持原 OS 线程，Worker 回派保持逻辑 Context，执行线程可能改变。
- 在部署中取得的 `ContextHandle` 通过弱引用访问原 Context。持有句柄不会延长部署寿命，部署停止后提交任务返回 `DeploymentUnavailable`。见[跨线程回派示例](../examples/context_handle.rs)。
- `vertx.new_context()?` 每次创建新的逻辑 Context，`deployment_id()` 为 `None`。同一个句柄可反复提交任务。两个独立 Context 也可能在同一条 EventLoop 线程上执行，见[隔离示例](../examples/event_loop_affinity.rs)。
- `context_handle.spawn(future)?` 返回单个任务的 `TaskHandle`。通过 `context_handle.spawn_blocking(...)` 提交的同步工作在默认阻塞池执行，保留来源 Context 的 ID。

普通回调内可用 `ContextHandle::try_current()?` 取得当前执行句柄，不创建新 Context。跨线程前用 `ctx.handle()` 保存原目标。需要特定执行器能力时，`EventLoopContext::try_current()` 和 `WorkerContext::try_current()` 只在匹配的普通受管执行中可用。裸 Tokio 任务、同步 blocking、停止清理和其他执行器无法取得相应能力。仅观察身份用 `diagnostics::ExecutionInfo::current()`。

## Context 隔离

`ContextFuture` 在**每次 poll** 前设置 CURRENT，返回 Pending/Ready 或 panic 时立即恢复。
ContextGuard 不可 Send，也不跨 await 保存。Future 取消时，在所属执行环境中设置 Context 后析构用户状态。
Worker 的 Context 就绪队列每次派发一个 poll；Pending 后释放执行权，析构也与普通 poll 互斥。
同 Context 的其他任务可在该 Future 等待时执行。EventBus 的异步订阅默认可交错轮询任意数量的消息。需要逐条完成时设置 `.max_concurrency(1)`。同一 EventLoop 上的其他订阅也可以在等待期间执行。

Worker 以一次 poll 为调度单位。如果一次 poll 内总能取到消息，其他任务就得继续等。为此，受管 Worker 订阅每取出 64 条消息就主动让出一次，详见[消费循环](eventbus.md#消费循环)。框架无法抢占正在执行的同步回调。

```text
poll(A): CURRENT=A → poll user A → restore
poll(B): CURRENT=B → poll user B → restore
poll(A): CURRENT=A → poll user A → restore
```

`ExecutionInfo::current()` 读取执行身份，框架外和裸 Tokio 任务返回 `None`。`ctx.deployment()` 返回所属部署句柄，实例级 Context 返回 `None`。
blocking 闭包沿用来源 Context，物理线程属于选定的阻塞池。

| 字段 | EventLoop 任务 | 它的 blocking 闭包 | await 返回后 |
|---|---|---|---|
| `context_id` | 来源 ID | 同一 ID | 同一 ID |
| `threading_model` | EventLoop | EventLoop | EventLoop |
| `executor_thread` | EventLoop | Blocking | EventLoop |

EventLoop 在所属线程构造受管包装，并同时校验 poll 与 drop 的线程亲和性。线程私有执行依靠 LocalSet 串行。
Worker 的执行门覆盖同一 Context 的普通 poll 和 drop。用户析构 panic 时，先恢复 Context、Dispatch、Span 并释放执行门，再由执行器处理 panic。
部署、路由和监听等共享注册状态仍同步处理跨线程准入。

EventLoop 初始化记录实例 ID、EventLoop ID 和实际 ThreadId，受管 poll 校验物理位置。
Worker 和阻塞池的原生线程启动/退出时设置和清除物理线程类型。

## EventLoop 直接派发

EventLoop 的 OS 线程、启动握手及退出回收由项目管理；每个线程保留 Tokio current-thread runtime + LocalSet。
不再使用 LocalPoolHandle 或等待本地 `tokio::task::JoinHandle` 的代理任务。

```text
跨线程派发 → 目标 EventLoop 命令队列 → 一个本地任务 → 用户 Future
同目标 EventLoop 的受管派发 ──────────→ 一个本地任务 → 用户 Future
```

- 跨线程命令传递 Send factory，!Send Future 在目标线程创建；每个任务只创建一个本地 Tokio 任务。
- 同线程受管任务直接排入本地调度器。跨线程提交经过命令队列，结果经 oneshot 返回。两条路径都不会内联执行新 Future。
- EventLoop 从无界命令队列一次领取最多 8 条，有命令就处理。跨批累计处理 64 条后主动让出执行权。执行每条命令前检查停止信号，已领取但未执行的命令和队列余项都在所属 EventLoop 上析构。持续发送业务消息需要背压时，选用有界邮箱。
- `Vertx::builder().build()` 校验配置并等待线程就绪，初始化失败时回收已创建的线程。`Vertx::try_new()` 使用默认配置。
- 一个 EventLoop 上各任务在 await 处交替执行。长时间的同步 I/O、CPU 计算或阻塞锁会拖住整条线程，必须移到阻塞池或独立执行器。框架无法抢占用户同步代码。

## 共享 TCP 监听

同一个 Vertx 实例内，多个部署可以共用一个监听 socket。每个作用域在同一地址只能登记一次。

| `ctx.listen_tcp` 和 `ctx.serve_tcp` 的调用方式 | 监听结果 |
|---|---|
| 不同部署使用相同固定地址 | 共享该地址，与部署组无关 |
| 同一次 `deploy_many` 的成员使用相同 IP 和端口 0 | 共用一个系统分配的端口 |
| 分别调用 `deploy` 或分属不同批次，使用端口 0 | 各自分配端口 |
| 同一成员同时监听两次端口 0 | 两个独立端口，其他成员按登记顺序分别加入 |

```rust
// Echo::start 中，每个实例都传 0。
let listener = ctx.listen_tcp(([127, 0, 0, 1], 0).into()).await?;

// 主程序一次部署两个实例，再读取实际地址。
let group = vertx.deployment_builder().deploy_many(2, |_| Echo).await?;
let addrs = group.tcp_addrs()?;
```

同组成员优先加入同一 IP 上自己尚未登记、且仍有同组成员用端口 0 监听的最早一项。多个服务应按相同顺序注册，监听模式和连接上限必须匹配。没有可加入的监听时，系统分配新端口。显式指定实际地址仍可跨组加入。实例级 `vertx.serve_tcp` 使用端口 0 时每次独立分配。

| 入口 | 适用场景 | 谁持有连接 |
|---|---|---|
| `Vertx::serve_tcp` / `EventLoopContext::serve_tcp` | 需要统一的连接限额、关闭信号和服务句柄 | 框架为每条连接启动受管任务，处理函数借用 `TcpConnection` |
| `EventLoopContext::listen_tcp` | 需要自己控制何时 `accept()`、如何派发连接 | 应用拿到原生 `TcpStream`，可交给受管任务 |
| `vertx_rs_axum::serve_axum(&vertx, ...)` | 已有 Axum Router，需要在 EventLoop 提供 HTTP 服务 | TCP 任务持有连接，Hyper 驱动 HTTP/1.1，Axum 执行路由 |

```text
共享 TcpListener → FIFO 等待队列 → 最早等待的 EventLoop → 原生 TcpStream
```

- 等待者轮流独占一次接收。暂时忙的 Verticle 在下一次 `accept()` 时重新排队。没人等时，连接留在操作系统的监听队列。
- 首次绑定的 EventLoop 驱动监听 socket。领取连接的 EventLoop 驱动已接收的 socket。停止首个注册的部署后，仍注册的 Verticle 可以继续接收。
- 原始监听要求本实例当前 EventLoop。随后只能在登记时的 Context 里轮询 `accept()`，接收器为 `!Send`。线程或归属不匹配返回 `ContextMismatch`。
- `TcpListener` 保存登记 ID、取消信号和弱引用。保留它时，作用域仍可注销登记，EventLoop 仍可退出。
- 取消一次 `accept()` 会释放等待位置，接收器仍可再次接收。绑定和接收的系统错误通过 `TcpIo` 返回，包含操作、地址及错误类别。

[可运行示例](../examples/tcp_shared_listener.rs) · [停止部署](lifecycle.md#停止部署)

### 受管 TCP 服务

| 从 [TCP 入口](../src/net.rs) 跟代码 | 负责的工作 |
|---|---|
| [listener.rs](../src/net/listener.rs) | 绑定地址、登记共享监听、注销最后一个监听 |
| [budget.rs](../src/net/budget.rs) | 按地址复用连接额度，旧连接存活时保留额度 |
| [server/connections.rs](../src/net/server/connections.rs) | 领取许可、接收连接、派发和回收连接任务 |
| [server.rs](../src/net/server.rs) | 启动服务、协调排空期限、发布关闭结果 |

`vertx.serve_tcp(addr, handler)` 启动实例服务，处理器须为 `Send`。`ctx.serve_tcp(addr, handler)` 固定在当前 EventLoop，允许处理器捕获 `Rc`。两者都可在本地连接 Future 里持有 `!Send` 状态。显式配置用 `serve_tcp_with_options(addr, options, handler)`。处理器借用 `TcpConnection` 读写，调用 `wait_for_stop_signal()` 等待排空。原始 I/O 错误保存在 `VertxError::TcpIo` 的 source 中。

- 同一实例的同一绑定地址共用一个连接上限，默认 1024。服务先拿到许可，再等 `accept()`，许可一直保留到 socket 析构。容量耗尽时，新连接留在系统监听队列。
- 受管监听调用 `listen(128)` 设置系统监听队列，请求的队列长度还受操作系统限制。`TcpServerOptions::with_max_connections_per_address` 设置框架的按地址连接上限。
- 同地址的服务必须设置相同上限。原始 `listen_tcp` 和 `serve_tcp` 在同地址互斥，冲突返回 `InvalidOptions`。最后一份注册退出就释放监听 socket，旧连接仍占用该地址的预算，使用相同上限的服务可重新绑定并复用预算。
- 受管服务沿用同一监听器的 FIFO 等待顺序。领取连接的 EventLoop 负责该连接的 I/O 和处理任务。Axum 适配 crate 为请求提供 `ConnectInfo<SocketAddr>`，路由和中间件在该任务中运行。
- 连接处理失败时在服务的 Context 上[同步报告异常](diagnostics.md#异常路由)，服务继续接收。绑定错误直接由启动 Future 返回，终止接收错误还可通过 `wait_closed()` 观察。
- 单个服务的连接登记表只由所属 EventLoop 读写，使用 `Rc<RefCell<_>>`。`TcpServer` 可以跨线程传递关闭期限和取消信号，并接收最终结果。同地址的监听登记和连接预算由多个 EventLoop 共享，仍使用同步原语。
- 实例可用 `close_with_drain(&[TcpServer], grace)` 同时启动指定服务的排空，并在排空后关闭。服务按句柄身份选择，共享端口的其他服务可继续接收，直到实例开始关闭。排空使用统一的单调时钟，过期结果在监听登记与连接完成清理后发布。

[网络示例与运行命令](examples.md#tcp-与-http-示例) · [服务关闭](lifecycle.md#关闭实例与服务)

## 相关主题

[生命周期与关闭](lifecycle.md)、[原生 Worker 调度与 Future 组合](worker-and-futures.md)。
