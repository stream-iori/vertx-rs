# vertx-rs 新手学习路径

从一次请求开始。先跑程序、看输出，再顺着 `main`、`run` 和 `start` 读源码。先熟悉这三个入口，遇到线程、错误或关闭问题时再查主题文档。

在仓库根目录运行。Rust 版本要求见 [Cargo.toml](../Cargo.toml)。下列示例自带请求方和接收方，可以直接运行。

## 1. 部署一个 Verticle

```sh
cargo run --example ping_pong
```

预期输出 `ping -> pong`。沿着这条链读 [ping_pong.rs](../examples/ping_pong.rs)。

```text
main 构建 VertxRuntime → runtime.vertx()
  └─ deploy → start 注册 PING 并调用 handler
       └─ deploy 返回部署组 → 应用发 request → handler 回复 pong
            └─ group.stop 停止部署 → runtime.close 回收实例线程
```

- 应用持有不可克隆的 `VertxRuntime`，负责配置实例异常回调和关闭。
- `runtime.vertx()` 借出 `&Vertx`。框架把同样的业务句柄传给 `start` 和 `stop`。可克隆它交给任务，克隆不会延长实例的运行时间。
- `vertx.deploy(Pinger).await?` 返回一个包含单个成员的 `DeploymentGroup`，此时 `start` 已返回，订阅已就绪。
- 服务端用 `bus.request_consumer(&PING)?.handler(...)` 注册回调。回调通过 `reply` 发出回复，应用用 `bus.request(&PING, ())` 等回复。`PING` 同时声明两端的类型。
- `main` 的 Tokio runtime 驱动应用 Future，VertxRuntime 创建自己的 EventLoop 和 Worker。`support::run_and_close` 限时运行示例流程，再调用 `close().await`，并保留业务和关闭错误。 [生命周期](lifecycle.md) · [示例辅助函数](../examples/support/mod.rs)

## 2. 串起两个部署

```sh
cargo run --example verticle_to_verticle
```

预期输出 `Hello, VERTX!`。先看 `run` 为什么先部署 `Uppercase`，再看 `Greeter::start` 怎样用异步 `handler` 等另一个服务的回复。两个 Verticle 运行在同一个 EventLoop 上。`Greeter` 等待回复时让出线程，`Uppercase` 可以继续处理。 [示例源码](../examples/verticle_to_verticle.rs) · [消费循环](eventbus.md#消费循环)

这里用 `RequestAddress<String, String>` 声明固定的请求和回复类型。试着把 `Uppercase` 处理器里的回复改成 `request.reply(42)`，看编译器在哪里报错，再恢复。 [固定请求地址](eventbus.md#固定请求地址)

## 3. 分清任务、部署和实例

```sh
cargo run --example task_lifecycle
```

| 动作 | 示例里的结果 |
|---|---|
| `drop(task)` | 调用方放下结果句柄，任务仍能完成 |
| `subscription.unregister().await` | 注销订阅并确认清理完成，再请求得到 `NoConsumer` |
| `group.stop().await` | 停止部署组 |
| `runtime.close().await` | 清理实例并等待所有执行器线程退出 |

`Counter` 的处理器在两次请求之间保留计数，应用用 `handler` 返回的句柄注销订阅。注销计数订阅后，应用用另一个地址验证部署仍能应答。 [示例源码](../examples/task_lifecycle.rs) · [受管任务](lifecycle.md#受管任务)

## 4. 选派发方式和回调写法

| 想做什么 | 用哪个入口 | 调用方得到什么 |
|---|---|---|
| 偶尔派发一个短回调 | `vertx.run_on_context(...)` | `()`，调用方没有入队或执行确认 |
| 向一个订阅持续发消息 | `bus.send(...).await` | 确认入队，邮箱满时通常异步等空位 |
| 调用 Verticle 并等回复 | `bus.request(...).await` | 业务回复或错误 |
| 向同一地址的所有订阅广播 | `bus.publish(...)` | 入队和丢弃的数量 |

`run_on_context` 从框架外调用时按调用线程选定 EventLoop，走无界队列。持续业务流量走有界 EventBus 邮箱。目标 Verticle 在 `start` 注册地址，在自己的 Context 处理消息。 [外部派发示例](examples.md#external_dispatch-外部派发) · [EventBus](eventbus.md)

```rust
use std::time::Duration;
use vertx_rs::{RequestAddress, Result, Vertx};

const PING: RequestAddress<(), &'static str> = RequestAddress::new("ping");
const DELAYED_PING: RequestAddress<(), &'static str> = RequestAddress::new("delayed-ping");

fn install_handlers(vertx: &Vertx) -> Result<()> {
    vertx.run_on_context(|_| println!("callback ran"));

    let bus = vertx.event_bus();
    bus.request_consumer(&PING)?.handler(|request| request.reply("pong"))?;

    let instance = vertx.clone();
    bus.request_consumer(&DELAYED_PING)?.handler(move |request| {
        let instance = instance.clone();
        async move {
            instance.sleep(Duration::from_millis(100)).await?;
            request.reply("pong")
        }
    })?;
    Ok(())
}
```

在 Verticle 的 `start` 中调用 `install_handlers`。`run_on_context` 的回调返回 `()`。第一个 `handler` 直接回复，第二个 `handler` 返回 Future，等待定时器后显式回复。框架负责驱动 Future，等待时 EventLoop 可以推进其他任务。同步阻塞操作和长计算用 `execute_blocking` 交给 Worker。 [消费循环](eventbus.md#消费循环) · [执行模型](execution-model.md)

## 5. 看操作何时开始

| 入口 | 何时生效 |
|---|---|
| `run_on_context` | 调用时提交，受管任务首次 poll 时执行回调 |
| `close` / `close_with_drain`、`stop` | 调用时发起，返回的 Future 等待清理结果。`closed` / `stopped` 可单独等待 |
| `deploy`、`execute_blocking`、TCP 启动 | 调用时确定归属，首次 poll 时尝试准入 |
| `send`、`request` | 首次 poll 时开始路由，并等待入队或回复 |
| `sleep` | 调用时确定期限，通过 `.await` 获取结果 |

## 6. 按需要继续

| 想学什么 | 从哪里开始 | 观察什么 |
|---|---|---|
| 定时广播 | `cargo run --example timers` | 消费者在 `start` 中注册，周期回调广播三次。两个接收端分别读到 `[1, 2, 3]`。 [定时器](timers-and-config.md) |
| 延迟回复 | `cargo run --example deferred_reply` | `sleep().await` 让出线程，等到期后在同一个 EventLoop 回复。 [定时器](timers-and-config.md) |
| 启动 TCP 服务 | [TCP 与 HTTP 示例](examples.md#tcp-与-http-示例) | 先看 `serve_tcp` 如何处理一条连接，再在 `tcp_framed_request` 中看一条连接如何传输多帧。 |
| 请求超时 | `cargo run --example request_timeout` | 调用方得到 `Timeout`，请求仍在队列，处理器的迟到回复得到 `ReplyClosed`。 [EventBus](eventbus.md) |
| 队列满了怎么办 | `cargo run --example bounded_mailbox` | `send(...).await` 等空位，`publish` 跳过满邮箱并返回入队和丢弃数。 [背压](streams.md) |
| Worker 与同步计算 | `cargo run --example pipeline` | 从下游向上游启动。Hasher 用 `execute_blocking` 计算，Worker 用 `handler` 收集五个结果。 [执行模型](execution-model.md) |
| 业务错误和异常 | `cargo run --example error_handling` | `fail` 回复业务拒绝，`handler` 上报单条错误并继续接收。 [诊断](diagnostics.md) |
| 父子部署和关闭 | `cargo run --example nested_deployment`，再运行 `cargo run --example graceful_shutdown` | 根部署等待直接子部署清理，外部关闭等待超时后仍可继续等待。 [生命周期](lifecycle.md#父子部署) |

其余场景按需查阅 [示例目录](examples.md)。
