# vertx-rs 0.3 设计文档索引

用 Rust Future、独立的 Worker 与阻塞线程池和 Tokio I/O 驱动实现 Vert.x 5 的单进程执行核心。

```text
应用创建 Vertx，发起部署并显式等待 close()
  ├─ Vertx                 实例任务、根部署、共享 EventBus
  ├─ EventLoopContext      普通部署，绑定一条 EventLoop 线程
  ├─ WorkerContext         Worker 部署，普通 poll 和析构按 Context 串行
  └─ BlockingExecutor      绑定来源 Context 的同步任务提交句柄
两种 Context 通过 ctx.handle() 跨线程回派，受管回调内也可用 ContextHandle::try_current()?
停止阶段传入 StopContext，应用负责业务收尾，框架负责回收资源和线程
```

## 主题导航

| 文档 | 阅读用途 |
|---|---|
| [可运行示例](../examples/README.md) | 按问题选程序，查看预期输出和单文件接入方法 |
| [新手学习路径](getting-started.md) | 运行第一个 Verticle，再学习服务调用、任务和关闭 |
| [执行模型与 Context](execution-model.md) | 线程亲和性、Context 隔离、EventLoop 派发、共享 TCP 监听及初始化 |
| [生命周期与关闭](lifecycle.md) | 具名部署、[受管任务](lifecycle.md#受管任务)、父子部署、部署组、排空与关闭 |
| [EventBus](eventbus.md) | 类型化地址、Requester、有界邮箱、请求取消、消费者归属及[分组限额](eventbus.md#限制队列外的工作) |
| [Stream、Sink 与背压传输](streams.md) | Receiver 转消息流、通用 pipe 和向 EventBus 逐条发送 |
| [Tokio Time 与配置](timers-and-config.md) | Tokio Time、默认配置、blocking 顺序及工具链依赖 |
| [错误与可观测性](diagnostics.md) | 异常路由、错误聚合、诊断快照、日志及 panic 边界 |
| [示例运行顺序](examples.md) | 用图看清请求、排队、回复和停止的顺序 |
| [与 Vert.x 5 的对照与范围](scope.md) | 能力对照、范围边界及官方语义依据 |
| [原生 Worker 调度与 Future 组合](worker-and-futures.md) | Worker 调度、wake 合并及 Future 组合语义 |
| [验收与测试组织](testing.md) | 验收要求、测试分组、fixture 及常用命令 |

## 建议阅读顺序

- **初次了解**　[可运行示例](../examples/README.md) → [新手学习路径](getting-started.md) → [示例运行顺序](examples.md) → 按需读主题文档。
- **开发维护**　按下表进入对应主题，再核对[验收与测试要求](testing.md)。

| 修改内容 | 优先阅读 |
|---|---|
| Context、线程与派发 | [执行模型](execution-model.md)、[Worker 调度](worker-and-futures.md) |
| 部署、任务与关闭 | [生命周期](lifecycle.md) |
| 路由、消费者与消息队列 | [EventBus](eventbus.md) |
| Stream、Sink 与 pipe | [背压传输](streams.md) |
| TCP 监听、连接限额与 HTTP 接入 | [共享 TCP 监听](execution-model.md#共享-tcp-监听)、[网络示例](examples.md#tcp-与-http-示例) |
| Tokio Time、blocking 与构建配置 | [Tokio Time 与配置](timers-and-config.md)、[执行模型](execution-model.md) |
| 错误、日志与诊断 | [错误与可观测性](diagnostics.md) |

## 从公开方法找实现

| 从哪里读 | 继续跟到哪里 |
|---|---|
| [`Vertx` 的创建与关闭](../src/vertx.rs) | [创建线程池](../src/vertx/builder.rs) · [排空服务和回收线程](../src/vertx/shutdown.rs) |
| [默认与具名阻塞池](../src/blocking_pool.rs) | [启动与回收](../src/blocking_pool/registry.rs) · [有序执行](../src/blocking_pool/queue.rs) · [取消与完成](../src/blocking_pool/job.rs) |
| [`Vertx` 的实例服务](../src/vertx/services.rs) | [提交异步任务](../src/context/spawn.rs) · [提交 blocking 任务](../src/context/blocking.rs) |
| [`TaskHandle` 的等待与取消](../src/task.rs) | [执行器与任务结果](../src/task/managed.rs) · [登记与批量取消](../src/task/registry.rs) · [恢复追踪上下文](../src/task/trace.rs) · [等待清理](../src/task/wait.rs) |
| [`Vertx` 和 Context 的部署入口](../src/vertx/deploy.rs) | [登记与提交](../src/vertx/submission.rs) · [驱动 start 和 stop](../src/vertx/lifecycle.rs) |
| [`EventLoopContext`、`WorkerContext` 和 `ContextHandle`](../src/context/public.rs) | [检查当前执行身份](../src/context/current.rs) · [每次 poll 和析构时恢复 Context](../src/context/future.rs) |
| [`EventBus::consumer` 和手动收件](../src/eventbus/registration.rs) | [运行处理器](../src/eventbus/consumer.rs) · [投递消息](../src/eventbus/delivery.rs) |

## 维护约定

- 设计正文按主题维护，公共 API 或执行语义变化时同步更新对应主题。
- 已有真实下游 `../agent-cluster`。项目不承担历史版本兼容和迁移要求，文档描述当前设计与用法。
- 版本、Edition、MSRV 与依赖特性以 [Cargo.toml](../Cargo.toml) 为准。
- 修改实现前先阅读[开发约定](../AGENTS.md)和相关主题，测试安排见[验收与测试组织](testing.md)。
