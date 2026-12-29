# vertx-rs 开发约定

适用于整个仓库。修改前先阅读 [设计索引](docs/index.md)及相关主题；用户本次明确要求优先。

## 项目边界与文档入口

Rust Future + 独立的 Worker 与阻塞线程池 + Tokio IO 驱动实现 Vert.x 5 的单进程执行核心。

- 范围及模块设计见 [docs/index.md](docs/index.md)，仅按任务需要扩展能力。
- 版本、Edition、MSRV 和依赖特性以 [Cargo.toml](Cargo.toml) 为准，不擅自提高 MSRV。
- 已有真实下游 `../agent-cluster`，可核对其使用方式。项目不承担历史 API 兼容或版本迁移要求，不为旧 API 保留兼容层。

## 修改原则

- 先检查 git 状态，保护已有未提交改动，不覆盖或撤销无关内容。
- 先查代码、测试、配置、日志或历史再判断；区分事实与推断，缺少证据时明确说明。文档与实现冲突时先确定修正对象。
- 避免无关改动；必要的结构调整应有明确收益，不因历史约定固定文件名或目录。
- 优先使用现有 std/Tokio 能力；新增依赖、unsafe 或动态类型包装须说明必要性。
- 公共 API 或执行语义变化时，同步更新导出、相关测试、示例及对应主题文档。

## 代码规范与风格

以读者能顺着公开入口找到实现、看清状态变化和资源归属为准。

| 关注点 | 约定 |
|---|---|
| 模块划分 | 同一职责的代码放在一起。文件同时承担多个独立职责时，按职责拆分，用具体名称标明用途。文件行数只作参考。 |
| `impl` 组织 | 同一模块内，同一类型、泛型约束相同且职责相关的固有方法优先合并。不同职责可随模块分开，约束不同的实现和 trait 实现各自独立。 |
| 阅读顺序 | 公开方法按使用顺序分组，例如创建、运行、关闭。辅助逻辑靠近调用处。模块内部细节默认私有，跨模块访问只开放必要范围。 |
| 控制流 | 优先用 `?`、提前返回和模式匹配减少嵌套。 |
| 复用与抽象 | 重复逻辑先考虑普通函数或泛型。多种类型需要生成同一组接口时再考虑宏，保留清晰可见的 `Send`、生命周期和线程约束。 |
| 异步与资源 | 用局部作用域标明锁和 guard 的释放点。析构顺序影响正确性时，在字段或释放点说明原因。 |
| 排版与注释 | 遵循 `rustfmt`，方法和逻辑段落之间留空行。`select!` 分支和较长的日志字段分行写。公开 API 用 Rustdoc 说明调用约束、错误和取消行为，内部注释解释设计原因。 |
| 测试组织 | 按行为分组，较大的单测移入同名模块下的 `tests.rs`。拆分集成测试时保留整组过滤入口，核对用例清单，更新受影响的命令和文档链接。 |

### 错误处理与 panic 边界

- 核心库生产代码禁用 `unwrap()`。测试和文档示例可以用。CI 单独检查 `vertx-rs --lib`。
- 调用方能处理的失败用 `Result`，正常缺失用 `Option`。优先用所有权消除无效状态。只有能说明代码为何保证条件成立时才用 `expect`，写明依据。
- 生命周期和资源注册表锁中毒时拒绝新增工作，返回 `VertxError::LockPoisoned { component }`。组件名用固定字符串，不带用户数据。
- 清理时仅取回仍能确认归属的资源。先释放锁，再析构、唤醒和通知。保留首错并追加清理错误，禁止统一忽略或清除锁中毒标记。
- 诊断失败时允许丢失样本，确保任务唤醒、业务结果和清理仍可推进。Worker 调度状态损坏时保留内部断言，禁止从损坏的队列继续调度。

### API 职责与资源归属

- 应用创建 `Vertx`，决定部署顺序、业务就绪与故障处理，在退出时显式等待 `vertx.close().await`。框架负责单次部署的启动和回滚、资源清理与线程回收。`vertx.deploy` 创建根部署，`ctx.deploy` 沿用当前归属。部署管理按 ID 查询，业务名称只用于展示。向原 Context 跨线程回派用 `ctx.handle()` 或在受管回调中用 `ContextHandle::try_current()?`，创建独立的实例级 Context 用 `vertx.new_context()?`。这些入口均返回 `ContextHandle`。
- 用 `vertx.event_bus()` 获取共享总线。发送可跨线程，注册绑定当前实例的受管 Context。复用地址用 `Sender` 或 `Requester`，预留许可绑定已选订阅，消息流保留原 Context 校验。回调统一用 `register`。通过 `EventLoopContext::event_bus` 注册时可以捕获 `Rc`，Worker 和共享 `EventBus` 要求回调及 Future 实现 `Send`。
- 常用操作直接调用，高级配置用 Builder。配置对象用 `with_xxx(value)` 设置，`xxx()` 读取。内部共用注册和校验逻辑，避免重复入口。
- 有资源归属的类型在 Rustdoc 中明确 Drop 的效果和等待清理的方法。见[资源释放表](docs/lifecycle.md#丢弃句柄时会发生什么)。

### 命名核心原则与规范

**让读者在使用处就能看懂对象的角色和操作的效果。含义准确、符合项目习惯的前提下，选最短的自然表达。**

- 类型和 trait 用 `UpperCamelCase`，模块、函数、变量和字段用 `snake_case`，常量用 `SCREAMING_SNAKE_CASE`。
- 同一概念统一用词。优先用 `runtime`、`vertx`、`ctx`、`context_handle`、`event_bus`、`message`、`request`、`reply_sender`、`deployment`、`subscription`。保留 `ctx`、`id`、`io`、`tcp` 等通用缩写，避免 `vx`、`h`、`msg_obs_rx` 等需要猜的简写。
- 按作用域补足信息。短循环里用 `for worker in workers` 即可。跨函数传递或同类对象并存时，写清用途、来源或归属。省去重复的类型信息，如用 `name` 代替 `name_string`。

| 场景 | 命名规则 | 示例 |
|---|---|---|
| 对象与角色 | 用具体名词，按角色区分同类对象，避免 `data`、`handle`、`ctx1`、`ctx2` | `message_body`、`vertx`、`parent_ctx`、`child_ctx` |
| 布尔值 | 用肯定式表达状态、存在性、能力或意图，读起来像判断条件 | `is_closed`、`has_consumer`、`can_retry`、`should_stop` |
| 集合与数量 | 集合用复数，数量用 `_count`，上限用 `max_` | `workers`、`worker_count`、`max_connections` |
| 索引与标识 | 用 `_index` 表示位置，`_id` 表示身份 | `worker_index`、`context_id` |
| 时间 | 区分时间点、截止时间和时长。整数写明单位，`Duration` 直接写用途 | `started_at`、`drain_deadline`、`timeout_ms`、`drain_timeout` |
| 结果与错误 | 写清所属操作。用 `?` 取出成功值后，按实际对象命名 | `close_result`、`cleanup_error`、`let deployment = vertx.deploy(verticle).await?;` |
| 函数与方法 | 动作用动词，访问器写明返回的对象。结合调用方阅读，省去重复信息 | `ctx.handle()`、`ctx.vertx()`、`deployment.stop()` |
| 创建与绑定 | `new_*` 明确创建独立身份。获取句柄或绑定已有资源用对象名，保留原归属 | `vertx.new_context()`、`ctx.blocking_executor(name)` |
| 配置与注册 | `*_builder()` 返回待提交的配置，`register_*` 立即注册资源。只创建 Builder 时不注册 | `ctx.deployment_builder()`、`event_bus.register_receiver(&address)` |
| 生命周期 | `begin_*` 立即发起，异步操作首次 poll 时发起并等待，`wait_*` 只等待结果。停止和注销沿用这套命名，`request` 用于消息请求 | `begin_close()`、`close().await`、`wait_closed().await` |

**提交前自查**　只看调用处，能否看出对象的用途、区分相邻变量、判断操作何时生效？在保持术语一致的前提下，删掉多余的词。

## 关键执行底线

- EventLoop 上的普通 Verticle 保持 OS 线程亲和性，支持 `!Send` 状态与 Future。跨线程回派复用捕获的 Context，提交不内联 poll。
- Context、Span、Dispatch 按每次 poll/drop 设置和恢复，覆盖失败与取消路径，guard 不跨 await；区分逻辑 Context 与物理线程。
- Worker 只执行 Future。同一 Context 的普通 poll/drop 互斥，异步等待释放执行权。同步阻塞或长 CPU 计算交给独立 BlockingPool。
- 默认与具名阻塞池各自限额，计入运行、就绪和有序等待的任务。只在同池同 Context 内保序。StopContext 复用这些池和限额，线程回收独立于业务队列。
- 停止与资源准入原子协调；完成通知晚于用户状态析构。部署失败、取消及回滚均需清理并保留原始与清理错误。
- 显式等待关闭，成功返回前完成线程 join；拒绝等待自身。取消不能抢占同步代码或中断已开始的 blocking，Drop 不替代异步清理。
- 调用用户回调、取消 token 或释放可能触发 Waker 的资源前释放注册表锁；执行门仅保持保证串行所需的同步范围。

具体语义见 [执行模型](docs/execution-model.md)、[生命周期](docs/lifecycle.md)、[消息通信](docs/eventbus.md)、[流传输](docs/streams.md)和[诊断](docs/diagnostics.md)。

## 测试与验证

先运行相关测试，按修改风险补回归用例；编写规则见 [测试指南](docs/testing.md)。
单 EventLoop 和单 Worker 的回归测试应覆盖等待 I/O、定时器和 blocking 时消息与心跳仍能推进。
Rust 行为或公共 API 变更完成后执行：

```sh
cargo build --lib
cargo test --tests
cargo test --doc
cargo clippy --all-targets -- -D warnings
cargo clippy -p vertx-rs --lib -- -D warnings -D clippy::unwrap_used
cargo fmt --all -- --check
git diff --check
```

修改生命周期、调度、EventBus、关闭或示例时，实际运行相关示例；跨模块变更运行全部三个：

```sh
cargo run --example ping_pong
cargo run --example pipeline
cargo run --example verticle_to_verticle
```

纯文档修改只检查内容、链接和差异，不重复运行 Cargo 检查。

## 沟通与提交

- 中文、大白话、结论先行，优先表格或 ASCII 图；交付简述改动、原因、实际验证及限制，不作未经验证的承诺。
- 提交、推送和发布遵循用户授权；已有授权继续执行，不重复询问。
