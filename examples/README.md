# vertx-rs 示例

第一次用，先在仓库根目录跑这三个。每个程序都能自行退出，网络示例自带本机客户端。

```sh
cargo run --example hello_world   # Hello, Vertx!
cargo run --example spawn         # 返回 42，再取消第二个任务
cargo run --example ping_pong     # ping -> pong
```

```text
应用
├─ Vertx::try_new()?                 创建实例
├─ vertx.event_bus()                 共享总线，注册时绑定当前 Context
├─ vertx.spawn                       任务随实例关闭
├─ vertx.new_context()               创建独立 Context，返回 ContextHandle
├─ vertx.deployer().start            初始化完成后返回 deployment
│  └─ ctx                            部署的 Context
│     ├─ ctx.spawn                   任务随部署停止
│     └─ ctx.handle()                获取原 Context 的句柄，可跨线程提交任务
└─ vertx.close().await               应用等待实例清理和线程退出
```

表中的文件名就是运行命令里的示例名。标有 **单文件** 的示例可以直接[复制到新项目](#复制到新项目)。线程编号、端口和时间每次可能不同，程序会断言需要保持的关系。

## 01 基础

| 示例 | 读代码时看哪里 | 预期结果 |
|---|---|---|
| [hello_world](hello_world.rs) · 单文件 | 应用如何创建和关闭 `Vertx` | 取得任务结果，打印问候，等待实例关闭 |
| [spawn](spawn.rs) · 单文件 | 提交时的 `?` 和等待时的 `await?` | 第一个任务返回 42，第二个得到 `Cancelled` |
| [ping_pong](ping_pong.rs) · 单文件 | `deployer().start` 返回后可直接发请求 | `ping -> pong` |
| [local_state](local_state.rs) · 单文件 | 用 `consumer(&READ)?.respond_local(...)` 捕获 `Rc<RefCell<_>>`，在等待前结束借用 | 处理器读到 `[1, 2]` |
| [periodic_task](periodic_task.rs) · 单文件 | `ctx.run_until_stopping` 包住整个 Tokio 周期任务 | 打印 3 个节拍，停止部署后发送端关闭 |

## 02 执行模型

| 示例 | 想弄清的问题 | 预期结果 |
|---|---|---|
| [event_loop_affinity](event_loop_affinity.rs) · 单文件 | 查看 CPU 绑定，观察 Tokio `sleep` 唤醒后在哪继续 | 输出每条 EventLoop 的绑定状态，等待前后 `ContextId` 和 `ThreadId` 相同 |
| [context_isolation](context_isolation.rs) · 单文件 | 同一个线程是否等于同一个 Context | 线程相同，Context 按 A → B → A 切换 |
| [worker](worker.rs) · 单文件 | 用 `deployer().start_worker` 初始化 Worker 服务 | 分别显示 `EventLoop` 和 `Worker` |
| [spawn_blocking](spawn_blocking.rs) · 单文件 | 同步库调用放在哪里 | 同一个 Context，执行位置为 EventLoop → Worker → EventLoop |
| [admission_limits](admission_limits.rs) · 单文件 | 一个消费者分开接收文件和控制指令 | 文件 1 处理中，文件 2 排队，文件 3 被拒绝，收到继续指令后处理完前两份 |
| [ordered_blocking](ordered_blocking.rs) · 单文件 | 什么时候要显式保序 | 普通工作可并行，保序工作依次记录 `[1, 2, 3]` |
| [context_handle](context_handle.rs) · 单文件 | 外部线程如何回到一个部署 | 回调落在原线程和 Context，停止后拒绝提交 |

试着把 `event_loop_affinity` 中的 `sleep` 换成 `tokio::task::yield_now().await`，再看两次输出。线程亲和性由轮询任务的执行器保证。裸 `tokio::spawn` 不会继承受管 Context。

## 03 消息通信

按这个顺序读，先看数据怎么走，再看等待和错误。

```text
ping_pong       一问一答    respond → request
timers          一发多收    publish → 两个 receiver
bounded_mailbox 满了怎么办  try_send → recv → 重试
request_timeout 超时怎么办  request 超时 → recv → 回复失败
```

| 示例 | 适用场景 | 预期结果 |
|---|---|---|
| [verticle_to_verticle](verticle_to_verticle.rs) · 单文件 | 同一 EventLoop 上的服务互相调用 | `Hello, VERTX!` |
| [counter](counter.rs) · 单文件 | 复用 `Requester`，接收任务独占计数器 | `Add(3) -> 3, Add(4) -> 7, Read -> 7` |
| [typed_service](typed_service.rs) · 单文件 | `consumer(...)?` 配置并发，`respond` 返回业务 `Result` | 两次请求分别得到 `Ok(42)` 和 `Err(Overflow)` |
| [message_stream](message_stream.rs) · 单文件 | 用 `take` 和 `try_fold` 汇总三条消息 | `sum = 6` |
| [bounded_mailbox](bounded_mailbox.rs) · 单文件 | 对比满邮箱时的 `try_send` 和 `publish` | 99 被跳过，2 退回后重试，最终收到 `[1, 2]` |
| [request_timeout](request_timeout.rs) · 单文件 | 请求超时后再读邮箱 | 发送 21，超时后仍能取出 21，尝试回复 42 时得到 `ReplyClosed` |
| [request_cancellation](request_cancellation.rs) · 单文件 | 调用方取消等待，服务端感知取消 | `请求已取消` |
| [deferred_reply](deferred_reply.rs) | 异步等待后带关联标头回复 | `job-0: ALPHA` |
| [timers](timers.rs) · 单文件 | 用 Tokio 定时广播心跳 | 两个订阅者都收到 `[1, 2, 3]` |

## 04 生命周期与错误

| 示例 | 重点 | 预期结果 |
|---|---|---|
| [task_lifecycle](task_lifecycle.rs) · 单文件 | 丢弃任务句柄，单独注销订阅 | 分离任务仍完成，计数停用后健康检查仍能回复 |
| [deployment_management](deployment_management.rs) · 单文件 | 列出已启动的部署，按 ID 停止父部署 | 打印 `catalog` 和 `worker_initializer`，随后列表为空 |
| [nested_deployment](nested_deployment.rs) · 单文件 | 父部署通过 `ctx.deploy_worker` 启动子部署 | 父部署进入 `stop` 前，子部署已析构 |
| [error_handling](error_handling.rs) | 区分任务返回的业务错误和消息处理器异常 | 只有处理器失败触发回调，下一条请求成功 |
| [exception_handler](exception_handler.rs) · 单文件 | 先设置再清除 Context 回调 | 两次异常分别由 Context 和实例处理，后续任务返回 42 |
| [deployment_rollback](deployment_rollback.rs) | 第二个成员启动失败，首个成员清理失败 | 返回两类错误，两条路由都已注销 |
| [graceful_shutdown](graceful_shutdown.rs) | 业务通知应用关闭，应用限时等待 | 等待超时后清理继续，最终线程全部退出 |

`exception_handler` 会故意触发两次 panic，Rust 默认的 panic hook 会打印 `panicked`。`deployment_rollback` 会打印预期的错误日志。两个程序验证完结果都应以状态码 0 退出。

## 05 网络

| 示例 | 重点 | 预期结果 |
|---|---|---|
| [tcp_echo](tcp_echo.rs) · 单文件 | `serve_tcp` 接受连接，客户端读回四字节 | 本机临时端口回显 `ping` |
| [tcp_shared_listener](tcp_shared_listener.rs) · 单文件 | 两个部署用 `listen_tcp` 共用端口 | 同一端口、两个不同的 EventLoop |
| [tcp_framed_request](../adapters/codec/examples/tcp_framed_request.rs) | 长度前缀分帧后向 EventBus 发请求 | 同一连接收到 42 和 14 |
| [axum_http1](../adapters/axum/examples/axum_http1.rs) | Axum 路由与显式排空 | 同一 HTTP 地址返回两个 EventLoop ID |

## 06 综合实践

| 示例 | 重点 | 预期结果 |
|---|---|---|
| [pipeline](pipeline.rs) | 两个 Hasher 将计算交给 Worker，结果邮箱施加背压 | 收到五组校验和，最终 `close=closed` |
| [external_dispatch](external_dispatch.rs) | 复用 Context，观察 Worker，再调用另一个部署 | 两个回调复用 Context，诊断快照里能找到阻塞工作 |
| [message_traces](message_traces.rs) | 应用任务异步读取 1/1024 采样的消息记录 | 打印导出数和丢弃数 |
| [eventbus_bytes](../adapters/codec/examples/eventbus_bytes.rs) | 在应用边界处理四字节整数 | 21 得到 42，非法长度被拒绝 |
| [eventbus_codec](../adapters/codec/examples/eventbus_codec.rs) | 批量报价协议和业务校验 | 5 件共 3948 分，区分协议错误和业务拒绝 |

四个适配器示例需要指定 Cargo 包名。

```sh
cargo run -p vertx-rs-codec --example tcp_framed_request
cargo run -p vertx-rs-axum --example axum_http1
cargo run -p vertx-rs-codec --example eventbus_bytes
cargo run -p vertx-rs-codec --example eventbus_codec
```

## 复制到新项目

用 Rust 1.100.0 或更高版本。把新项目放在 `vertx-rs` 旁边，使用 Edition 2024。在新项目的 `Cargo.toml` 中补充以下依赖，复制一个标有 **单文件** 的示例到 `src/main.rs`，执行 `cargo run`。

```toml
[dependencies]
vertx-rs = { path = "../vertx-rs" }
tokio = { version = "1.54", features = ["rt", "macros", "sync", "time", "net", "io-util"] }
```

这组 Tokio 特性覆盖所有单文件示例。`message_stream` 还需要在依赖中加入 `futures = "0.3"`。`hello_world` 只需显式启用 `rt` 和 `macros`。带 `mod support;` 的核心示例还使用[辅助代码](support/mod.rs)和仓库的日志依赖，建议先在仓库内运行。

[示例详解](../docs/examples.md) · [执行模型](../docs/execution-model.md) · [生命周期](../docs/lifecycle.md) · [消息通信](../docs/eventbus.md)
