# 变更记录

## 未发布

### API 变更

- **破坏性变更**　实例级阻塞执行器改用 `vertx.new_context()?.blocking_executor(name)?`。已有 Context 直接调用 `ctx.blocking_executor(name)?`，启动配置仍用 `VertxBuilder::blocking_pool`。
- **破坏性变更**　移除 `EventBus::register_receiver` 和 `register_receiver_with_capacity`，手动收件改用 `consumer(&address)?.receiver()?`。移除 `ConsumerOptions`，在 Builder 上设置 `queue_capacity` 和回调专用的 `max_concurrency`。等待请求方放弃回复改用 `ReplySender::wait_closed`。
- **破坏性变更**　部署配置入口改为 `deployment_builder()`，批量部署用 `deploy_many()`。进程级 panic 退出策略改用 `diagnostics::enable_process_abort_on_panic()`。
- **破坏性变更**　需要回复头时使用 `Requester::request_full`，带消息头发送使用 `Sender::send_with_options`。
- **破坏性变更**　移除 `EventBus::request_with_options` 和 `EventBus::publish_with_options`。自定义请求用 `requester(&address).with_options(options).request(body)`，带消息头的广播用 `sender(&address).with_header(key, value).publish(body)`。消息头按需复制。
- **破坏性变更**　移除 `WorkerVerticle`、`WorkerContext`、Worker 池和线程数配置。所有部署固定在 EventLoop 上，改用 `deploy` 或 `deploy_many`。同步任务使用独立的默认池（16 条线程、128 个名额）或具名池。实际执行线程新增 `ExecutorThread::Blocking`。池满返回 `Overloaded`，未注册的名称返回 `BlockingPoolNotFound`。
- **破坏性变更**　移除 `spawn_ordered_blocking`。在启动时用 `BlockingPoolOptions::with_ordered(true)` 配置同池同 Context 顺序，使用 `ctx.blocking_executor(name)?.spawn(f)?` 提交。详见[阻塞工作](docs/timers-and-config.md#阻塞工作)。
- **破坏性变更**　阻塞检测默认每秒扫描一次，EventLoop 采用 `with_event_loop_threshold`（2 秒），阻塞池采用 `with_blocking_threshold`（60 秒）。替换原先分开的 poll 和 blocking 阈值。仅在扫描发现持续阻塞时告警。`with_blocked_thread_check_interval(None)` 同时关闭线程采样。
- **破坏性变更**　删除快照的 `ready_tasks`。默认直接使用执行器 Waker，就绪阶段仅在启用 `with_task_details(true)` 且有采集名额时可见。框架生成的任务 Span 需用 `with_task_spans(true)` 开启，应用 Span 和 Dispatch 继续传播。
- 移除逐任务调度、管道收尾日志，以及请求超时和广播丢弃的逐次 WARN。保留请求错误、广播报告和累计计数。
- **破坏性变更**　`VertxError::Panic`、`JoinError::Panic`、`VertxError::Other` 和 `VertxError::DeploymentStartFailed` 携带 `diagnostics::Failure`。用 `VertxError::other(...)` 和 `VertxError::deployment_start_failed(...)` 创建错误。`Io` 和 `TcpIo` 保留原始错误和转换现场。用 `VertxError::trace()` 查看位置和调用栈。
- 首次构建实例会串接已有的 panic hook。默认隔离受管 panic，应用可在入口调用 `diagnostics::enable_process_abort_on_panic()`，先打印堆栈再结束整个进程。详见[异常策略和 Release 配置](docs/diagnostics.md#定位异常与选择退出策略)。
- **破坏性变更**　任务句柄由 `JoinHandle<T>` 改名为 `vertx_rs::task::TaskHandle<T>`，不保留旧别名。显式导入和类型标注需更新，等待和取消行为保持不变。
- 新增 `VertxError::LockPoisoned { component }`，可通过 `kind() == "lock_poisoned"` 识别。部署注册表中毒后拒绝新部署，查询仍返回能验证为运行中的部署，实例关闭结果包含该故障。
- 新增 `ContextHandle::try_current()`。
- **破坏性变更**　移除 `DeploymentBuilder::start` 和 `start_worker`。服务统一实现 `Verticle`，通过 `deploy` 部署。需要配置名称时使用 `deployment_builder().name(...)`，显式名称会跳过对象命名回调。
- 业务就绪、任务退出和重试策略由应用管理。任务结果通过 `TaskHandle` 返回，异常回调保留任务 ID 和部署名，移除仅用于监督的任务名。
- 异常回调改收 `&ExceptionEvent<'_>`，默认错误日志省略原始错误正文。聚合清理错误时保留部署 ID。诊断快照新增 `waiting_replies`。
- `vertx.deployments()` 和 `vertx.deployment(id)` 只返回已启动且尚未开始停止的部署句柄。`Verticle` 可定义业务名称，部署句柄和诊断快照均可读取。
- EventBus 新增可复用的 `Requester` 和 `Receiver::into_stream`。请求可用 `into_reply_sender` 或 `into_body_and_reply` 拆分，`ReplySender` 支持 `is_closed` 和 `wait_closed`。
- 应用通过 `Vertx::try_new()?` 或 `Vertx::builder().build()?` 直接获得可克隆的实例。移除独立的运行时所有者和应用托管入口。应用在成功和错误路径都要显式等待 `vertx.close().await` 或 `vertx.close_with_drain(...).await`。丢弃句柄只释放引用。
- **破坏性变更**　消费者统一用 `EventBus::consumer` 和 `ConsumerBuilder::register`。移除 `register_local` 和 EventLoop 专用总线类型，两种入口都支持捕获 `Rc`。
- **破坏性变更**　移除 `ThreadingModel` 和 `ExecutorThread::Worker`。`ExecutionInfo.event_loop_id` 直接返回来源 EventLoop ID。关闭阶段 `WorkerJoin` 改为 `BlockingJoin`，阻塞检测阈值读取改用 `blocking_threshold()`。
- `deployment_builder().deploy_many` 的成员提交或启动失败统一返回 `BatchDeploymentFailed`，单成员批次也保留 `cause` 和空的 `rollback`。
- Axum 适配器新增 `serve_axum_local`，使用默认 TCP 配置在当前 EventLoop 启动服务。
- `DiagnosticsOptions`、`ShutdownOptions` 和 `PipeOptions` 统一使用 `with_xxx(value)` 配置、`xxx()` 读取。
- `Vertx` 管理实例工作，`EventLoopContext` 管理部署任务、消费者与子部署。停止时使用 `StopContext`。
- `ctx.handle()` 取得原 Context 的句柄，`vertx.new_context()?` 创建独立的实例级 Context。两者都返回 `vertx_rs::ContextHandle`，支持跨线程提交任务，用 `id()` 读取逻辑身份。
- 单个部署返回 `Deployment`，批量入口返回可迭代的 `DeploymentGroup`。
- `spawn` 接受任意 Future 输出，返回 `Result<TaskHandle<T>>`。`spawn_blocking` 立即提交，默认并行。
- `begin_*` 同步发起，异步关闭、停止和注销在首次 poll 发起。`wait_closed()` 和 `wait_stopped()` 只等待结果。
- 异常处理采用同步回调，Context 的 `set_exception_handler` 优先于 `VertxBuilder::exception_handler`，缺省时用 `tracing` 记录错误。普通任务的业务错误只通过任务输出返回。
- 错误分类跟随枚举改名。按日志字段 `error_kind` 筛选请求超时或拒绝时，使用 `request_timeout` 和 `request_rejected`。
- TCP 和流传输分别从 `net`、`stream` 导入。TCP 保留原始 I/O 错误，`PipeError<E>` 保留传输和关闭错误。
- 时间统一用 `tokio::time`。删除框架的定时器、定时回调、句柄和专用取消错误。用 `Vertx::spawn` 提交受管 Future，用 `run_until_stopping` 组合停止信号。
- **破坏性变更**　EventBus 的消息地址和请求地址统一实现 `eventbus::Address`。移除 `on_message`、`on_request`、`respond` 和 `respond_local`。同步和异步回调都用 `consumer(&address)?.register(...)?`。请求通过 `request.reply(value)` 回复或 `request.fail(code, reason)` 拒绝。手动收件用 `consumer(&address)?.receiver()?`。
- 消息类型与配置集中到 `vertx_rs::eventbus`，显式请求和回复使用 `Request`、`ReplySender`。地址只描述数据类型，应用在边界转换。字节适配器单独放在 `vertx-rs-codec`。
- `event_bus.sender(&address)` 支持 `address()`、`with_header`、`with_headers` 和 `with_options`。`send` 和 `try_send` 沿用默认配置，`send_with_options` 只对本次投递整体覆盖配置。
- **破坏性变更**　EventBus 移除逐消息追踪、阶段计时、批量导出和 `dropped_message_observations`。删除 `message_observation`、`take_message_observer`、`recv_traced` 及相关类型。消费者使用接收任务的日志上下文，跨服务关联可用[业务消息头](examples/deferred_reply.rs)。任务级追踪、异常堆栈和队列统计保留。
- 诊断增加在途处理数、迟到回复和立即发送拒绝计数。移除 `automatic_reply_failures`，迟到回复统一计入 `late_replies`。

### 修复

- 串行处理器同步等待自身请求时，在入队前返回 `WouldDeadlock`。调用方离开后，回复仍返回 `ReplyClosed`。受管消息回调返回该错误时继续消费，不触发异常回调。
- 外部保留的有序 blocking 句柄不再阻止部署停止、清理闭包执行或实例关闭。
- EventBus 处理器返回子任务的 `TaskCancelled` 时，框架报告单条消息失败，订阅继续处理下一条消息。
- 部署和关闭阶段的日志订阅器发生可展开的 panic 时，框架继续执行生命周期清理。
- 手动邮箱在最后一次已提交的发送退出并释放队列后才完成部署清理。保留 Receiver 不延长部署寿命。

### 验证

- 新增独立的 Axum 接入项目、可执行的 README 示例和 Linux、macOS CI。
