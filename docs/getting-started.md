# vertx-rs 新手学习路径

从一次请求开始。先跑程序、看输出，再顺着 `main`、`run` 和 `start` 读源码。先熟悉这三个入口，遇到线程、错误或关闭问题时再查主题文档。

在仓库根目录运行。Rust 版本要求见 [Cargo.toml](../Cargo.toml)。下列示例自带请求方和接收方，可以直接运行。

## 1. 部署一个 Verticle

```sh
cargo run --example ping_pong
```

预期输出 `ping -> pong`。沿着这条链读 [ping_pong.rs](../examples/ping_pong.rs)。

```text
main 构建 Vertx
  └─ deploy → start 注册 PING，并用 spawn_local 启动消费循环
       └─ deploy 返回部署组 → 应用发 request → 消费循环 reply → 应用收到 pong
            └─ group.stop 停止部署 → close 回收实例线程
```

- `Vertx` 是实例句柄。应用创建它，框架把所属实例的 `&Vertx` 传给 `start` 和 `stop`。
- `deploy(...).await?` 返回一个包含单个成员的 `DeploymentGroup`，此时 `start` 已返回，订阅已就绪。把持续接收的循环交给 `spawn_local`，让 `start` 能完成。
- `vertx.event_bus()` 取得 Bus。服务端用 `bus.consumer(&PING)` 注册，应用用 `bus.request(&PING, ())` 等待回复，`PING` 声明两端的类型。回复遇到 `ReplyClosed` 时结束本条请求，继续接收下一条。
- `main` 的 Tokio runtime 驱动应用 Future，Vertx 创建自己的 EventLoop 和 Worker。示例末尾的 `support::finish` 调用 `close().await`，并保留业务和关闭错误。 [生命周期](lifecycle.md) · [示例辅助函数](../examples/support/mod.rs)

## 2. 广播给多个订阅者

```sh
cargo run --example timers
```

两个订阅者都用 `bus.consumer(&HEARTBEAT)` 注册，各自读到 `[1, 2, 3]`。对照上一例看地址类型和投递结果。 [示例源码](../examples/timers.rs)

| 示例 | 地址类型 | 调用方拿到什么 |
|---|---|---|
| `ping_pong` | `RequestAddress<(), &'static str>` | `request` 等一位消费者回复 `pong` |
| `timers` | `MessageAddress<u32>` | `publish` 返回每次广播的入队和丢弃计数，订阅者各自处理消息 |

## 3. 串起两个部署

```sh
cargo run --example verticle_to_verticle
```

预期输出 `Hello, VERTX!`。先看 `run` 为什么先部署 `Uppercase`，再看 `Greeter::start` 怎样使用同一个 EventBus 调另一个服务。两个 Verticle 运行在同一个 EventLoop 上。`Greeter` 等待回复时让出线程，`Uppercase` 可以继续处理。 [示例源码](../examples/verticle_to_verticle.rs) · [消费循环](eventbus.md#消费循环)

这里用 `RequestAddress<String, String>` 声明固定的请求和回复类型。服务端用 `bus.consumer(&UPPERCASE)` 注册，调用方用 `bus.request(&UPPERCASE, name)` 发起请求。试着把 `Uppercase` 的回复改成 `request.reply(42)`，看编译器在哪里报错，再恢复。 [固定请求地址](eventbus.md#固定请求地址)

## 4. 分清任务、部署和实例

```sh
cargo run --example task_lifecycle
```

| 动作 | 示例里的结果 |
|---|---|
| `drop(task)` | 调用方放下结果句柄，任务仍能完成 |
| `task.abort()` 后 `task.await` | 收到 `TaskCancelled`，消费循环已释放订阅，再请求得到 `NoConsumer` |
| `group.stop().await` | 停止部署组，本例会运行 `Counter::stop` |
| `vertx.close().await` | 清理实例并等待所有执行器线程退出 |

看 `Counter` 如何用 `Rc<Cell<_>>` 在同一个 EventLoop 内共享计数。示例通过 `group.single_member()` 取得唯一成员并派发任务。需要在后台任务里继续调用实例服务时，可以像下一步的 Hasher 一样克隆 `start` 收到的 `Vertx`，关闭所有权仍由应用侧持有。 [示例源码](../examples/task_lifecycle.rs) · [受管任务](lifecycle.md#受管任务) · [执行模型](execution-model.md)

## 5. 按需要继续

| 想学什么 | 运行什么 | 观察什么 |
|---|---|---|
| 请求超时 | `cargo run --example request_timeout` | 调用方得到 `Timeout`，队列里仍可取到请求，迟到回复得到 `ReplyClosed`。 [EventBus](eventbus.md) |
| 队列满了怎么办 | `cargo run --example bounded_mailbox` | `try_send` 立即报错，`send` 等空位，`publish` 跳过满队列并返回本次的计数。 [背压](streams.md) |
| Worker 与同步计算 | `cargo run --example pipeline` | 从下游向上游启动。Hasher 用 `execute_blocking` 计算，Worker 用 `run_on_context` 收集五个结果。 [执行模型](execution-model.md) |
| 业务错误和异常 | `cargo run --example error_handling` | `fail` 回复业务拒绝，`processing().run(...)` 上报单条错误并让消费循环继续。 [诊断](diagnostics.md) |
| 父子部署和关闭 | `cargo run --example nested_deployment`，再运行 `cargo run --example graceful_shutdown` | 根部署等待直接子部署清理，外部关闭等待超时后仍可继续等待。 [生命周期](lifecycle.md#父子部署) |

其余场景按需查阅 [示例目录](examples.md)。
