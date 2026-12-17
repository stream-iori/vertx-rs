# 第一个服务

[返回索引](index.md) · [依赖与可编译示例](../README.md)

初次使用先运行 [hello_world](../examples/hello_world.rs) 和 [spawn](../examples/spawn.rs)。下面三个例子依次展示服务就绪、本地状态和外部回派。

```sh
cargo run --example ping_pong
cargo run --example local_state
cargo run --example context_handle
```

[全部示例和预期输出](../examples/README.md) · [复制到新项目](../examples/README.md#复制到新项目)

## 1. 等服务就绪

```rust
use vertx_rs::{Result, Vertx, eventbus::RequestAddress};

const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");

async fn run(vertx: &Vertx) -> Result<()> {
    let deployment = vertx.deployer().start(async |ctx| {
        ctx.vertx().event_bus().respond(&DOUBLE, |n| async move { n * 2 })?;
        Ok(())
    }).await?;
    assert_eq!(vertx.event_bus().request(&DOUBLE, 21).await?, 42);
    deployment.stop().await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
```

`deployer().start(...).await` 成功后，初始化和注册已经完成。Worker 服务可用 [`deployer().start_worker`](../examples/worker.rs)。用 [`vertx.deployments()`](../examples/deployment_management.rs) 查看已启动的部署。需要自定义清理时实现 `Verticle`，在 `start` 注册，在 `stop` 释放自己的资源。

| 要做什么 | 调用方 | 接收方 |
|---|---|---|
| 发一条消息 | `send` 发给一个订阅者，`publish` 广播 | `on_message` |
| 请求一个结果 | `request` | `respond` 自动回复 |
| 拒绝请求或延迟回复 | `request` | `on_request` 手动处理 |

自己循环读取时，两种地址都用 `receiver`。设置回调并发或捕获本地状态时用 `consumer`。见[消息通信](eventbus.md)。

需要持续消费时，在 `start` 中完成必要的业务初始化，再用 `ctx.spawn` 启动消费循环并保存任务句柄。直接在 `start` 中等待无限循环会让部署一直处于启动阶段。见[计数器示例](../examples/counter.rs)。

## 2. 选定工作归属

| 任务 | 写法 | 停止时机 |
|---|---|---|
| 服务内维护 `Rc` 状态 | `ctx.spawn(async move { ... })?` | 部署停止 |
| 在外部线程向服务提交工作 | [保存原 Context 的句柄](../examples/context_handle.rs) `let context_handle = ctx.handle();`，之后调用 `context_handle.spawn(...)` | 原部署停止 |
| 跨服务共享后台任务 | `vertx.spawn(...)` | 实例关闭 |
| 一组实例任务复用同一线程和 Context | 复用 `vertx.new_context()?` 返回的 `ContextHandle` | 实例关闭 |
| 阻塞第三方库 | `ctx.spawn_blocking(f)?.await?` | 未开始可取消，已开始等待返回 |

`ctx.vertx()` 显式访问实例。`vertx.deploy(...)` 创建根部署，`ctx.deploy(...)` 创建子部署。通过 `vertx.event_bus()` 获取总线，注册时自动绑定当前 Context。回调捕获 `Rc` 时在 EventLoop 上用 `consumer(&address)?.respond_local(...)`，见[本地状态](../examples/local_state.rs)。

## 3. 处理任务结果

```rust
use vertx_rs::{EventLoopContext, Result};

async fn compute(ctx: &EventLoopContext) -> Result<u32> {
    let job = ctx.spawn(async { 42 })?;
    Ok(job.await?)
}
```

提交可能因关闭被拒绝。等待的 `JoinError` 表示取消、panic、自等待或执行器失败。若任务本身返回 `Result`，等待后仍能区分业务错误。丢弃句柄会分离等待者，后台任务需要自行处理业务错误。

[任务取消](../examples/spawn.rs) · [任务错误与消息异常](../examples/error_handling.rs) · [Context 和实例异常回调](../examples/exception_handler.rs)

## 4. 正常关闭

应用先保存业务结果，再等待 `vertx.close().await`，避免业务出错时提前返回。业务可以通过 `oneshot` [通知应用关闭](../examples/graceful_shutdown.rs)。需要排空指定 TCP 服务时，应用等待 `vertx.close_with_drain(&[server], grace).await`。

[线程模型](execution-model.md) · [消息](eventbus.md) · [生命周期](lifecycle.md) · [示例](examples.md)
