# vertx-rs 公共 API 重构与执行模型强化

基线 `2c6b578`，Rust 1.100.0。以下为实施顺序与验收结果。只改本 workspace，无历史兼容层，保留 Tokio Time 和现有消息路由，不提高 MSRV，不新增依赖或 unsafe。

> 本文保留 `caa0070` 的历史验收数据。当前闭包部署使用 [`deployer().start`](../docs/lifecycle.md)，异常回调接收 [`ExceptionEvent`](../docs/diagnostics.md#异常路由)。P7 的错误流已移除，后续改为 [Context 和实例同步异常回调](../docs/diagnostics.md#异常路由)。P8 后续改为[由 EventBus 注册消费者](../docs/eventbus.md)，注册时绑定当前 Context。下方失败消息的历史耗时包含当时的队列读取，当前[基准](../docs/testing.md)改用串行确认消息。

## 执行契约

普通部署从目标线程构造、start、消息和 TCP 回调、受管任务 poll/drop 到 stop、析构都在同一 EventLoop OS 线程。一个 EventLoop 可承载多个独立 Context。每次 poll/drop 进入并恢复 Context、Span、Dispatch，guard 不跨异步等待。Worker 普通 poll/drop 按 Context 互斥，允许换线程。同步工作在固定 Worker 池执行。注册表锁外唤醒、取消、析构。停止与准入协调，先析构再通知完成，关闭成功须 join。

| 顺序 | 改动 | 验收 |
|---|---|---|
| P0 | 固定基线、执行身份与单线程进度测试 | 单 EventLoop 和单 Worker，IO、定时器、blocking 等待时消息与心跳可运行 |
| P1 | 同步 `begin_close`、`begin_stop`、`begin_unsubscribe` 与异步等待分离 | 禁用 select 分支无副作用，拒绝自等待，取消等待不中断已发起的清理 |
| P2 | 任意 Future 输出、JoinHandle、AbortHandle、JoinError | 提交、执行、业务错误分离，分离等待者、取消、panic、析构与结果顺序 |
| P3 | EventLoopContext、WorkerContext、StopContext 按能力提供接口 | 本地允许 !Send，Worker 要求 Send，停止只允许清理 |
| P4 | ContextHandle 捕获固定执行目标，删除 run_on_context | 跨线程回派保持身份，实例与部署独立，保留句柄不阻止关闭 |
| P5 | 立即提交 spawn_blocking，显式 ordered 按来源 FIFO | 共享固定池、排队取消、运行不可抢占、重入和自等待检查 |
| P6 | 单次部署返回 Deployment，批量组迭代，增加 deploy_with_start | 根与子归属、就绪、取消回滚、清理权限和错误聚合 |
| P7 | I/O 错误链和有界错误流，删除同步异常回调 | 默认 1024、零关闭、单读者、满载计数、关闭排空、业务错误自行处理 |
| P8 | EventBus 只发送，绑定 Context 注册接收与处理器 | 固定归属，保持背压、追踪、自等待、默认串行与发送性能 |
| P9 | Runtime.run 独占借用并自动普通关闭 | 成功、失败、取消、panic、聚合错误、显式排空 |
| P10 | TCP 默认入口、泛型 PipeError、模块边界和示例 | Tokio IO、背压、关闭、公共 API 编译约束 |
| P11 | 同机前后性能对照与线程组合评估 | 任务吞吐回退超过 10% 须定位处理，消息两条路径连续五轮均达到 mpsc 的 80% |
| P12 | 全工作区验收和文档 | 测试、示例、独立工程十轮、格式、Clippy、文档、打包；保留 Linux CI，本地 macOS 验收 |

## 执行记录

2026-12-12，macOS 本机。执行范围为本工作区及 `tests/downstream`。未更改其他项目，未发布版本。

### P0–P10 交付

| 项目 | 实现和验证入口 |
|---|---|
| 亲和、跨线程、生命周期 | [Context 和 ContextHandle](../src/context/public.rs)、[执行测试](../tests/integration/facade.rs)、[生命周期](../docs/lifecycle.md) |
| 任务与 blocking | [JoinHandle](../src/task.rs)、[共享 Worker 池](../src/context/blocking.rs)、[等待与取消测试](../tests/integration/blocking.rs) |
| 关闭和清理 | [关闭实现](../src/vertx/shutdown.rs)、[未轮询、取消、自等待与清理](../tests/integration/shutdown.rs) |
| 消息和诊断 | [注册与投递](../docs/eventbus.md)、[当前异常路由](../src/context/exception_handler.rs)、[错误隔离测试](../tests/integration/errors.rs) |
| TCP 和管道 | [TCP 服务](../src/net/server.rs)、[PipeError](../src/stream.rs)、[独立工程](../tests/downstream/src/main.rs) |
| 入门 | [最小接入](../README.md)、[示例索引](../docs/examples.md) |

- 一个 EventLoop 加一个 Worker 时，用通道保持同步 Worker 工作未完成。等待中的 TCP 接收、定时心跳与 EventBus 请求仍有进度。该测试不保证用户在 EventLoop 上执行同步阻塞时仍能推进。
- 验证禁用的 `select!` 分支不会触发部署、部署组、订阅、TCP 或运行时关闭。同步 `begin_*` 可立即发起，取消等待不撤销清理。
- 有序 blocking 队列需要同时存放不同闭包和返回类型，内部用 `Box<dyn FnOnce(...) + Send>` 统一排队。每个调用者仍通过自己的强类型 `JoinHandle<T>` 取回结果。
- 克隆后的普通 I/O 和 TCP 绑定错误都能通过 `Error::source` 取得原始 `std::io::Error`，可继续读取系统错误码。

### P11 性能

基线和改版使用相同工具链、锁文件与 release 参数。任务基准将两版可执行文件交替跑 5 轮，每轮预热 2 次，取 7 次的中位数。下表给出 5 轮的中位耗时。提交计时包含任务首次 poll，清理计时包含结果回收。吞吐变化按基线耗时除以新版耗时再减 1 计算。

| EventLoop | 诊断 | 任务数 | 提交 ms 旧 → 新 | 提交吞吐变化 | 清理 ms 旧 → 新 | 清理吞吐变化 |
|---:|---|---:|---:|---:|---:|---:|
| 1 | 关 | 1000 | 0.526 → 0.550 | -4.4% | 0.449 → 0.454 | -1.1% |
| 1 | 关 | 10000 | 5.288 → 5.526 | -4.3% | 4.487 → 4.721 | -5.0% |
| 1 | 开 | 1000 | 0.669 → 0.717 | -6.7% | 0.656 → 0.690 | -4.9% |
| 1 | 开 | 10000 | 6.843 → 7.131 | -4.0% | 6.824 → 7.130 | -4.3% |
| 2 | 关 | 1000 | 0.425 → 0.436 | -2.5% | 0.398 → 0.417 | -4.6% |
| 2 | 关 | 10000 | 3.983 → 4.354 | -8.5% | 3.659 → 3.990 | -8.3% |
| 2 | 开 | 1000 | 0.642 → 0.691 | -7.1% | 0.877 → 0.888 | -1.2% |
| 2 | 开 | 10000 | 6.082 → 6.361 | -4.4% | 8.863 → 9.235 | -4.0% |

任务吞吐有回退，提交最差为 −8.5%，清理最差为 −8.3%，均在 10% 阈值内。单次运行会受机器负载影响。

`cargo bench --bench messaging -- gate` 连续 5 次独立进程。单发送方、单 EventLoop、一个消费者、容量 256，默认诊断，详细消息追踪关闭。下表以每轮 Tokio mpsc 为基准。

| 轮次 | mpsc 条/秒 | Receiver | 默认同步 Handler |
|---:|---:|---:|---:|
| 1 | 8,686,294 | 93.43% | 84.91% |
| 2 | 8,744,890 | 89.95% | 87.12% |
| 3 | 8,677,270 | 91.99% | 87.86% |
| 4 | 8,278,945 | 90.98% | 80.54% |
| 5 | 8,694,875 | 92.38% | 86.95% |

两条路径每轮均超过 80%。Handler 最低 80.54%，余量有限。此结果仅适用于上述场景。额外运行 `messaging` 与 `messaging_load`，覆盖异步 Handler、多生产者、不同地址、消息追踪和慢读者。慢读者时观测批次允许丢失。

`cargo bench --bench execution` 对比不同线程数。每组预热一次，取七轮中位数，单位为每项摊销微秒。最后一列包含消息投递、同步失败与错误流读取。

| EventLoop / Worker | 实例任务 | 固定 Context | 并行 blocking | 有序 blocking | 部署加停止 | 失败消息 |
|---|---:|---:|---:|---:|---:|---:|
| 1 / 1 | 1.165 | 1.124 | 0.569 | 0.475 | 11.227 | 0.280 |
| 2 / 2 | 1.111 | 1.084 | 0.896 | 0.585 | 10.099 | 0.279 |
| 4 / 4 | 1.756 | 1.170 | 1.675 | 1.083 | 11.584 | 0.286 |

这些任务本身几乎不做计算，线程越多未必越快。保留现有线程数默认值，按业务压测调整。

### P12 验收

- 工作区编译、319 项单元和集成测试、40 项文档测试通过，含编译失败用例。移除同步异常回调相关用例，新增错误流、异步关闭和线程回派测试。
- 工作区及独立工程 Clippy 拒绝警告，格式检查通过。公开 API 缺少文档检查、Rustdoc 拒绝警告、相对链接与差异检查通过。
- 22 个示例及独立工程 10 轮 HTTP、EventBus、Worker、服务排空和端口重绑通过。
- 3 个 crate 用独立目标目录打包并验证。建议重复验证相同版本号时使用全新目录，避免旧构建缓存。本机未纳入版本控制的锁文件含已撤回的依赖版本，使用干净源码快照重新离线解析也通过，未修改本机原锁文件。
- 本地未运行 Linux。保留现有 macOS 和 Linux CI 配置，本次未验证远端 CI。

```sh
cargo package --workspace --allow-dirty --offline --target-dir "$(mktemp -d)"
```

完整命令和对照条件见[测试指南](../docs/testing.md)。

## P7 后续调整与验收

- 普通任务的业务错误归等待者。框架捕获异常时只选一个同步回调，Context 优先，实例默认回调兜底。都未设置时用 `tracing` 记录。核心示例通过开发依赖 `tracing-appender` 在后台写日志，库的运行时依赖不变。
- 回调使用 `Arc<dyn Fn(&VertxError) + Send + Sync>`，同一位置可接受不同闭包类型，调用前只复制引用并释放注册表锁。替换期间，已经开始的回调可以执行完毕。
- macOS 本机通过 327 项单元及集成测试、41 项文档测试、22 个示例及独立工程 10 轮验证。覆盖回调重入、异常隔离、关闭与回调析构同时失败。未在本地运行 Linux。
- 按 P11 的单发送方条件连续运行 5 次，正常投递吞吐相对 Tokio mpsc，Receiver 为 88.56%–92.45%，默认同步消息处理器为 87.70%–88.88%。未安装自定义异常回调或日志订阅器。
