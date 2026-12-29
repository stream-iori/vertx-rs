# 与 Vert.x 5 的对照与范围

[返回文档索引](index.md)

## 能力总表

以下对照 Vert.x Core 5 和 vertx-rs 的当前能力。vertx-rs 聚焦单进程执行核心，HTTP/1.1 放在独立的 Axum 适配 crate。 [Vert.x Core 手册](https://vertx.io/docs/vertx-core/java/) · [Vert.x API](https://vertx.io/docs/apidocs/io/vertx/core/Vertx.html)

| 能力 | Vert.x 5 | vertx-rs |
|---|---|---|
| EventLoop 线程亲和性 | 普通 Verticle 在分配的 EventLoop 线程上执行 | 同样保持 OS 线程亲和性，Verticle 和本地 Future 可以持有 `!Send` 状态 |
| 业务入口与 Context | `Vertx` 提供实例服务，`Context` 可用于派发和保存局部数据 | `Vertx` 提供实例服务，普通部署和 Worker 分别使用 `EventLoopContext`、`WorkerContext` |
| 外部派发 | `Vertx.runOnContext` 派发回调并返回 `void`，持有 `Context` 时可以向其派发 | `ctx.handle()` 复用原 Context，`vertx.new_context()?` 创建独立 Context。两者都返回 `ContextHandle`，调用 `spawn` 提交 `Send` 任务并取得 `TaskHandle` |
| Worker 普通执行 | 同一个 Worker Verticle 实例串行执行，可以换线程 | 同一 Context 的普通 `poll` 和析构串行，可以换线程。Worker Verticle 和 Future 要求 `Send` |
| blocking 执行 | `executeBlocking` 默认按来源 Context 有序，传 `false` 可并行 | `spawn_blocking` 立即提交，默认允许并行。`with_ordered(true)` 在同一池内按 Context 保序 |
| 内部 blocking 池 | 框架单独使用内部池处理文件系统、TLS 等操作 | 停止回调复用业务阻塞池。关闭时临时线程负责回收执行池 |
| 命名 Worker 池与虚拟线程 | 支持命名 `WorkerExecutor` 和 Java 虚拟线程部署 | Worker Future 共享固定线程池。同步闭包可以选择具名阻塞池 |
| 阻塞线程检查 | 可配置检查间隔及 EventLoop、Worker 的执行耗时阈值 | 可启用独立检查线程，为 EventLoop、Worker 和 blocking 设置告警阈值 |
| 部署入口与结果 | `deployVerticle` 接受实例、工厂、类或名称，成功返回部署 ID | `deploy` 和 `deploy_worker` 接受已构造的对象，`deployment_builder().deploy_with_factory` 在目标 EventLoop 构造。单次部署返回 `Deployment`，批量部署返回 `DeploymentGroup`，可按 ID [查询和停止部署](lifecycle.md#查询和停止部署) |
| 父子部署 | 按部署 Context 建立父子关系，可逐级嵌套 | 当前保留一层直接子部署。深度、停止与回滚见[父子部署对照](#父子部署对照) |
| 多实例与配置 | `DeploymentOptions` 设置实例数和 JSON 配置，一次部署返回一个 ID。部分启动失败时回滚本批 | `deployment_builder().deploy_many` / `deployment_builder().deploy_many_workers` 接收实例数并把序号传给构造闭包，配置由闭包捕获。成员按顺序创建并启动，本批失败时回滚 |
| 异步启停与关闭 | `undeploy`、`close` 和 TCP `shutdown` 在调用时发起，Future 返回最终结果 | 异步操作首次 poll 发起，`begin_*` 立即发起，`wait_stopped` / `wait_closed` 只观察。关闭成功时线程已 join |
| 消息投递 | `send` 单发并返回 `EventBus`，`publish` 广播，`request` 等回复。 [Vert.x EventBus](https://vertx.io/docs/5.2.3/apidocs/io/vertx/core/eventbus/EventBus.html) | `send().await` 等消息进入选中的邮箱。`publish` 返回入队和丢弃计数，`request` 共用同一超时等待入队和回复 |
| 地址与消息类型 | 字符串地址，消费者以 `Message<T>` 读取消息体 | `MessageAddress<T>` 和 `RequestAddress<Req, Resp>` 约束投递方式、消息体和回复体。地址名支持常量和运行时字符串，重复使用可创建 `Sender` 或 `Requester` |
| 消费者 | `MessageConsumer` 提供 `handler`、`processor`，以及 `pause`、`resume` 和 `fetch` 控制投递 | `consumer(&address)?.register(...)?` 注册同步或异步回调，用 `request.reply(...)` 回复。异步回调默认不限并发。`EventLoopBus` 允许 `!Send` 回调及 Future，`EventBus` 要求 `Send` |
| EventBus 消息体 | 本地投递调用 `MessageCodec.transform`，跨节点由 codec 编解码 | 直接移动 Rust 值，应用在边界转换。字节协议使用独立的 `vertx-rs-codec` 包 |
| 流与背压 | `ReadStream`、`WriteStream`、`Pipe` 用于流控制和传输 | `pipe_to` 连接通用 `Stream` 和 `Sink`。`Receiver::into_stream` 可直接作为源。逐条 `send().await` 将邮箱背压传回上游。 [流传输](streams.md) |
| 共享 TCP 监听 | 同一主机的相同正端口共享固定端口，0 独立分配，相同负数共享随机端口 | 固定地址共享。同一批 `deploy_many` 的成员在相同 IP 上用 0 [共享随机端口](execution-model.md#共享-tcp-监听)，跨批独立分配 |
| TCP 服务与排空 | `NetServer` 管理连接回调，`shutdown` 排空服务 | `serve_tcp` 管理连接任务，支持同地址连接上限、单服务排空和实例显式排空 |
| HTTP 与 WebSocket | Core 提供 HTTP 客户端、服务端和 WebSocket | `vertx-rs-axum` 提供基于受管 TCP 的 HTTP/1.1 服务端 |
| TCP 客户端、文件系统、DNS、UDP、TLS | Core 提供对应 API | 当前框架范围为 TCP 服务端。连接 I/O 使用 Tokio，协议分帧由应用或适配器提供。 [分帧示例](examples.md#tcp-分帧与类型化请求) |
| Timer 与 Periodic | `setTimer`、`setPeriodic` 注册回调，通过 ID 取消。`timer()` 提供可取消的单次 Future | 在受管任务里直接使用 Tokio Time，用 `run_until_stopping` 等待本轮或停止 |
| Future 与组合 | `Future`、`Promise`，`Future.any` 等待任一个成功 | Rust Future、`Result`、oneshot。用 `futures::future::select_ok` 等待任一个成功 |
| 共享数据与集群 | `SharedData` 提供 map、锁和计数器，集群可跨实例共享数据与 EventBus | 单进程 EventBus，应用使用 std/Tokio 的共享原语 |
| 异常处理 | [Context.exceptionHandler](https://vertx.io/docs/apidocs/io/vertx/core/Context.html#exceptionHandler(io.vertx.core.Handler)) 接收未捕获的异常，实例提供默认回调 | [同步异常回调](diagnostics.md#异常路由)优先选当前 Context，其次选实例。`ExceptionEvent` 关联来源、阶段、部署和任务。业务错误通过 Rust 返回值处理 |
| 指标与诊断 | 通过 Metrics SPI 接入指标实现 | 提供 `diagnostics_snapshot()` 快照与 `tracing` 事件，指标导出由应用接入 |

## 父子部署对照

vertx-rs 当前的部署深度是 `根部署 → 直接子部署`。应用可用平级部署控制组件的启停顺序，用子部署将专属组件的清理交给父部署。 [项目生命周期](lifecycle.md#父子部署) · [Vert.x 部署管理源码](https://github.com/eclipse-vertx/vert.x/blob/435a2a4ac4bd6e074d5102e5e48a16e1e65bdffa/vertx-core/src/main/java/io/vertx/core/impl/deployment/DefaultDeploymentManager.java#L117)

| 对比项 | Vert.x 5 | vertx-rs |
|---|---|---|
| 谁发起部署 | 应用或 Verticle 通过 `Vertx.deployVerticle` 发起 | 实例句柄和 Context 都可发起部署 |
| 父部署如何选定 | 普通部署从调用时的 Context 取得父部署 ID。实例级调用创建根部署 | `vertx.deploy*` 创建根部署，`ctx.deploy*` 按该 Context 的归属创建部署，首次 poll 准入 |
| 子部署再发起部署 | 逐级关联，可创建孙部署 | 子部署用 `ctx.deploy*` 返回 `DeploymentDepthExceeded`，显式 `vertx.deploy*` 创建独立根部署 |
| 父部署等待子就绪 | 在 `start()` 返回的 Future 中串联子部署的 Future | 父 `start()` 可显式 `.await` 子部署，子部署启动成功后再完成父启动。业务依赖在 `start` 中初始化 |
| 停止单个子部署 | 可用子部署 ID 调用 `undeploy` | 可持子部署的 `Deployment` 或 `DeploymentGroup` 句柄调用 `stop().await` |
| 停止父部署 | 向各子部署发起清理，等待成功后执行父的停止流程 | 向各直接子部署发出停止信号，等子部署清理完再执行父的 `stop`，收集子部署清理错误 |
| 父启动失败 | 回滚已登记的子部署 | 已登记的子部署随父清理，包括尚在启动的子部署 |
| 子启动与父停止并发 | 子启动成功后若无法登记到父，卸载该子部署并返回部署失败 | 子部署在派发前登记。父停止会等待已登记子部署完成清理，之后的新提交被拒绝 |
| 平级部署的启停顺序 | 应用可按部署 ID 和 Future 串联启停 | 应用可按顺序等待 `deploy().await` 和 `stop().await` |

[Vert.x 停止顺序测试](https://github.com/eclipse-vertx/vert.x/blob/435a2a4ac4bd6e074d5102e5e48a16e1e65bdffa/vertx-core/src/test/java/io/vertx/tests/deployment/DeploymentTest.java#L572) · [Vert.x 启动回滚测试](https://github.com/eclipse-vertx/vert.x/blob/435a2a4ac4bd6e074d5102e5e48a16e1e65bdffa/vertx-core/src/test/java/io/vertx/tests/deployment/DeploymentTest.java#L608) · [vertx-rs 父子部署示例](examples.md#父子部署与关闭)

## 相关主题

[执行模型与 Context](execution-model.md)、[示例运行顺序](examples.md)。
