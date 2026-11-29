# 与 Vert.x 5 的对照与范围

[返回文档索引](index.md)

| 能力 | 对齐情况 / Rust 选择 |
|---|---|
| EventLoop 线程亲和性 | 对齐；支持 !Send 状态 |
| 业务入口和 Context | 应用和受管代码都通过 `Vertx` 调用服务。框架在库内按执行位置选取 Context |
| Worker 普通执行串行 | 对齐；允许线程迁移 |
| start/stop 就绪与关闭 | 异步钩子、根部署与一层直接子部署、受管任务取消及等待超时 |
| executeBlocking ordered | 默认有序，与 Worker Future 共用固定 OS 线程池，闭包返回一层 `Result` |
| 内部 blocking 池 | 实例关闭时启动一个线程，负责框架回收 Worker |
| 阻塞线程检查 | 可配置独立检查线程，按 EventLoop、Worker 和 blocking 的耗时阈值发出进行中告警 |
| send/publish/request/reply/fail | 提供；send 的有界背压和 pull Consumer 是 Rust 扩展 |
| 类型化消息与请求地址 | `MessageAddress<T>` 约束单向消息，`RequestAddress<Req, Resp>` 约束请求和回复。地址名支持常量和运行时字符串 |
| Consumer | `consumer()` 立即注册，`handler` 自动启动消费任务。Rust 等处理 Future 完成才取下一条，Vert.x 的 `Handler` 在回调返回后可继续投递 |
| ReadStream / WriteStream / Pipe | 使用 `recv`、`futures::Stream`、`Sink` 和 `pipe_to` 控制接收时机、背压、结束及失败 |
| TCP 共享监听 | 同实例内多部署共享同一绑定地址。普通 Verticle 按等待顺序领取原生 Tokio TCP 连接 |
| 受管 TCP 服务 | 同地址连接上限、服务级排空和实例显式排空。HTTP/1.1 由独立 Axum 适配 crate 提供 |
| Timer / Periodic | Future / tick 拉模型；保留创建时间起点与取消语义 |
| 多实例 | 返回 `DeploymentGroup`，按启动顺序访问成员，失败时回滚本批 |
| Future/Promise | Rust Future、Result、oneshot；不重复实现 Java 类型 |
| 任意成功的 Future 组合 | futures::future::select_ok；tokio::select! 等待先完成，不能等同 Future.any |
| 配置 | factory 接收 Arc<C> 强类型配置；不提供动态 Context KV |
| 外部调用 | `ExecutionInfo::current()` 返回 `None`。可通过 `Vertx::run_on_context` 提交实例级任务，或通过 `Deployment::spawn` 显式选定部署 |
| SharedData | 使用 std/Tokio 共享原语；不提供框架门面 |

本轮不包含 TCP 客户端门面、TCP/WebSocket/FileSystem/DNS 流适配、公开 reserve、字节预算、批量传输、集群 EventBus、EventBus 编解码器注册表、命名 WorkerExecutor、
Java 虚拟线程、动态部署、旧式按 ID 取消 Timer 和 metrics 服务端点。

TCP 协议的编码和解码可由适配器完成。 [长度前缀示例](examples.md#tcp_framed_request-tcp-分帧与类型化请求)

官方语义依据：[Context](https://vertx.io/docs/apidocs/io/vertx/core/Context.html)、
[VerticleBase](https://vertx.io/docs/apidocs/io/vertx/core/VerticleBase.html)、
[Message](https://vertx.io/docs/apidocs/io/vertx/core/eventbus/Message.html)、
[Vertx.close](https://vertx.io/docs/apidocs/io/vertx/core/Vertx.html)。

## 相关主题

[执行模型与 Context](execution-model.md)、[示例与共享状态](examples.md)。
