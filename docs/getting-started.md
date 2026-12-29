# 第一个服务

[返回索引](index.md) · [依赖与可编译示例](../README.md)

先看 [ping_pong](../examples/ping_pong.rs) 的一次请求，再看 [counter](../examples/counter.rs) 的两次累加。只想提交和取消任务可以从 [spawn](../examples/spawn.rs) 开始。

```sh
cargo run --example ping_pong
cargo run --example counter
```

[全部示例和预期输出](../examples/README.md) · [复制到新项目](../examples/README.md#复制到新项目)

## 1. 等服务就绪

```rust
use vertx_rs::{EventLoopContext, Result, Verticle, Vertx, eventbus::RequestAddress};

const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");

struct Double;

impl Verticle for Double {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        ctx.event_bus().consumer(&DOUBLE)?.register(|request| {
            let doubled = request.body() * 2;
            request.reply(doubled)
        })?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    let service = vertx.deploy(Double).await?;
    let answer = vertx.event_bus().request(&DOUBLE, 21).await?;
    assert_eq!(answer, 42);
    println!("21 -> {answer}");
    service.stop().await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
```

`vertx.deploy(Double).await?` 会等 `Double::start` 完成。此时消费者已注册，可以发请求。`service.stop().await` 会等框架注销消费者。只用到受管资源时，可以省略 `stop`。如果还要等待业务数据写完，在 [`Verticle::stop`](../examples/graceful_shutdown.rs) 里处理。

[部署管理示例](../examples/deployment_management.rs)用 `ctx.deployment_builder().name("lookup").deploy_worker(Lookup)` 启动 Worker 子部署，再用 `vertx.deployments()` 查看已启动的部署。

```text
服务启动   consumer(&DOUBLE)? → register(...) 注册一次
调用方     request(&DOUBLE, 21) ──→ 回调读到 21
调用方     收到 42              ←── request.reply(42)
```

| 发送方式 | `register` 回调收到什么 | 怎么处理 |
|---|---|---|
| `send` 单发、`publish` 广播 | `Message<T>` | 读消息体，处理完成后返回 `Ok(())` |
| `request` 请求 | `Request<Q, R>` | `reply(value)` 回复，`fail(code, reason)` 拒绝，也可以[延迟回复](../examples/deferred_reply.rs) |

同步计算可以像[计数器](../examples/counter.rs)一样直接返回 `request.reply(total)`。需要等待其他服务时，同一个 `register` 也接受[异步回调](../examples/verticle_to_verticle.rs)。

自己控制收件顺序时用 `register_receiver`。在 `start` 中注册邮箱，再用 `ctx.spawn` 启动消费循环并保存任务句柄。直接在 `start` 中等待无限循环会让部署一直处于启动阶段。见[消息通信](eventbus.md)。

## 2. 选定工作归属

| 任务 | 写法 | 停止时机 |
|---|---|---|
| 服务内维护 `Rc` 状态 | `ctx.spawn(async move { ... })?` | 部署停止 |
| 在外部线程向服务提交工作 | [保存原 Context 的句柄](../examples/context_handle.rs) `let context_handle = ctx.handle();`，之后调用 `context_handle.spawn(...)` | 原部署停止 |
| 跨服务共享后台任务 | `vertx.spawn(...)` | 实例关闭 |
| 一组实例任务复用同一线程和 Context | 复用 `vertx.new_context()?` 返回的 `ContextHandle` | 实例关闭 |
| 阻塞第三方库 | `ctx.spawn_blocking(f)?.await?` | 未开始可取消，已开始等待返回 |

`ctx.vertx()` 显式访问实例。`vertx.deploy(...)` 创建根部署，`ctx.deploy(...)` 创建子部署。服务用 `ctx.event_bus()` 注册消费者，应用用 `vertx.event_bus()` 向同一总线发消息。订阅跟随注册时的 Context。

普通 Verticle 用 `ctx.event_bus().consumer(&address)?.register(...)?` 就能捕获 `Rc`。Worker 和 `vertx.event_bus()` 要求回调及 Future 实现 `Send`。详见[消费循环](eventbus.md#消费循环)和[本地状态示例](../examples/local_state.rs)。

## 3. 处理任务结果

```rust
use vertx_rs::{EventLoopContext, Result};

async fn compute(ctx: &EventLoopContext) -> Result<u32> {
    let job = ctx.spawn(async { 42 })?;
    Ok(job.await?)
}
```

提交可能因关闭被拒绝。等待的 `JoinError` 表示取消、panic、自等待或执行器失败。若任务本身返回 `Result`，等待后仍能区分业务错误。丢弃句柄会分离等待者，后台任务需要自行处理业务错误。

[任务取消](../examples/spawn.rs) · [主动拒绝与处理器异常](../examples/error_handling.rs) · [Context 和实例异常回调](diagnostics.md#异常路由)

## 4. 正常关闭

应用先保存业务结果，再等待 `vertx.close().await`，避免业务出错时提前返回。业务可以通过 `oneshot` [通知应用关闭](../examples/graceful_shutdown.rs)。需要排空指定 TCP 服务时，应用等待 `vertx.close_with_drain(&[server], grace).await`。

[线程模型](execution-model.md) · [消息](eventbus.md) · [生命周期](lifecycle.md) · [示例](examples.md)
