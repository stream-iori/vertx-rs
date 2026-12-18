# vertx-rs 示例

第一次用，先跑这三个。每个程序都会自己退出。

```sh
cargo run --example spawn       # 提交任务，收到 Hello, Vertx!，再取消另一个任务
cargo run --example ping_pong   # 发请求，收到 pong
cargo run --example counter     # 加 3 得 3，再加 4 得 7
```

打开 [counter.rs](counter.rs) 时先读 `run`，再看 `Counter::start`。

```text
run                        Counter::start
vertx.deploy(Counter) ───→ 初始化 total = 0，注册一次回调
counter.request(3).await → total += 3 → 回复 3
counter.request(4).await → total += 4 → 回复 7
```

其余示例按需查找。在仓库根目录运行 `cargo run --example 文件名`，省略 `.rs`。网络示例自带本机客户端。

## 消息怎么走

| 想看什么 | 示例 | 运行结果 |
|---|---|---|
| 一次请求和回复 | [ping_pong](ping_pong.rs) | `ping -> pong` |
| 回调记住上次的值 | [counter](counter.rs) | 两次回复分别为 3 和 7 |
| 两个服务互相调用 | [verticle_to_verticle](verticle_to_verticle.rs) | Greeter 等 Uppercase 回复，输出 `Hello, VERTX!` |
| 定时广播 | [timers](timers.rs) | 监控和审计都收到三次心跳 |
| 有界邮箱和并发收发 | [admission_limits](admission_limits.rs) | 文件 1 处理中，文件 2 排队，文件 3 被拒绝，继续指令仍能送达 |
| 调用方超时 | [request_timeout](request_timeout.rs) | 仍能取出 21，回复 42 时得到 `ReplyClosed` |
| 把业务错误作为结果返回 | [typed_service](typed_service.rs) | `Ok(42)` 和 `Err(Overflow)` |
| 等待后带消息头回复 | [deferred_reply](deferred_reply.rs) | `job-0: ALPHA` |
| 用流处理消息 | [message_stream](message_stream.rs) | 取三条消息求和，得到 6 |

## 任务在哪执行

| 想看什么 | 示例 | 运行结果 |
|---|---|---|
| 取回结果和取消任务 | [spawn](spawn.rs) | 第一个任务返回问候，第二个得到 `Cancelled` |
| 共享本地状态 | [local_state](local_state.rs) | `register_local` 回调读到任务写入的 `[1, 2]` |
| 同一线程上的不同 Context | [event_loop_affinity](event_loop_affinity.rs) | Context 按 A → B → A 切换，线程相同 |
| 从应用线程回到原部署 | [context_handle](context_handle.rs) | 回调落在原 Context，停止后拒绝提交 |
| 同步工作交给 Worker | [spawn_blocking](spawn_blocking.rs) | 同一 Context，执行位置为 EventLoop → Worker → EventLoop |
| 按提交顺序执行 | [ordered_blocking](ordered_blocking.rs) | 普通工作能并行，保序工作依次记录 `[1, 2, 3]` |

## 启动、失败与关闭

| 想看什么 | 示例 | 运行结果 |
|---|---|---|
| 父部署启动 Worker 子部署 | [deployment_management](deployment_management.rs) | 按 ID 停止 catalog，lookup 随之停止 |
| 主动拒绝和处理器出错 | [error_handling](error_handling.rs) | 依次得到 400、`ReplyClosed` 和 42，查看传感器故障的行号和调用栈 |
| 部署失败后回滚 | [deployment_rollback](deployment_rollback.rs) | 打印预期的启动和清理错误，正常退出 |
| 关闭时等待超时 | [graceful_shutdown](graceful_shutdown.rs) | 清理继续，应用等到线程退出 |

## 网络和综合用法

| 想看什么 | 示例 | 运行结果 |
|---|---|---|
| TCP 回显 | [tcp_echo](tcp_echo.rs) | 临时端口回显 `ping` |
| 两个部署共享一个端口 | [tcp_shared_listener](tcp_shared_listener.rs) | 两个不同的 EventLoop 各接收一条连接 |
| 多个实例分担计算 | [pipeline](pipeline.rs) | 两个 Hasher 处理五条消息，输出五个校验和和 `close=closed` |
| 抽样观察消息处理 | [message_traces](message_traces.rs) | 每 1024 条采样一次，打印阶段记录和丢弃数 |

下面三个示例需要指定 Cargo 包名。

| 命令 | 运行结果 |
|---|---|
| [`cargo run -p vertx-rs-codec --example eventbus_codec`](../adapters/codec/examples/eventbus_codec.rs) | 两字节数量解码后报价，3 件商品共 1350 分 |
| [`cargo run -p vertx-rs-codec --example tcp_framed_request`](../adapters/codec/examples/tcp_framed_request.rs) | 一条 TCP 连接上发送 21 和 7，收到 42 和 14 |
| [`cargo run -p vertx-rs-axum --example axum_http1`](../adapters/axum/examples/axum_http1.rs) | `GET / -> hello`，随后排空服务 |

## 复制到新项目

用 Rust 1.100.0 或更高版本，在本仓库旁边创建 Edition 2024 项目。把不含 `mod support;` 的核心示例复制到 `src/main.rs`，在 `Cargo.toml` 添加以下依赖。

```toml
[dependencies]
vertx-rs = { path = "../vertx-rs" }
tokio = { version = "1.54", features = ["rt", "macros", "sync", "time", "net", "io-util"] }
```

`message_stream` 还需要 `futures = "0.3"`。带 `mod support;` 的核心示例使用[日志与清理代码](support/mod.rs)，建议直接在仓库内运行。

[运行顺序图](../docs/examples.md) · [执行模型](../docs/execution-model.md) · [生命周期](../docs/lifecycle.md) · [消息通信](../docs/eventbus.md)
