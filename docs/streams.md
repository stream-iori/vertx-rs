# Stream、Sink 与背压传输

[返回文档索引](index.md)

`Receiver::into_stream()` 把消息或请求订阅转成 `Stream<Item = Result<M>>`，可直接用 `take`、`try_fold` 等组合器，见[消息流示例](../examples/message_stream.rs)。手动调用 `next()` 时先用 `std::pin::pin!` 固定流。每次在错误的 Context 读取会得到一次 `ContextMismatch`，不会取走消息。回到注册 Context 即可继续。关闭后返回 `None`，丢弃流自动退订。

```text
Stream<Result<T, E>> → 最多暂存一个元素 → Sink::poll_ready → start_send
                        ↑                    │
                        └──── Pending 时停止拉取 ┘
EOF → 等待 flush → 默认等待 close → 返回结果
失败 → 默认等待 close → 保留主错误与清理错误
```

| 环节 | 约定 |
|---|---|
| pipe_to / pipe_to_with_options | 跟随调用方的 Future，支持 !Send 和 !Unpin。可在 Verticle 的生命周期方法或异步消息处理器 中直接等待传输，也可在所属 EventLoop 用 `ctx.spawn` 启动本地传输 |
| 正常结束 | 始终等待 flush；`PipeOptions::close_on_success()` 默认 true，随后等待 close |
| Result 失败 | `PipeOptions::close_on_failure()` 默认 true，尝试 close；两个错误都保留在 `PipeError::TransferAndClose` |
| abort/timeout/Drop/panic | 释放尚未提交的元素和许可；不能异步 close，也不撤回已入队消息；panic 遵循调用方执行器处理 |

通用 pipe 每提交 64 个元素主动让出一次执行权，避免连续 Ready 的自定义流独占线程。
这不提供全局公平性、字节预算或吞吐保证。调用方借用 sink 并关闭 close_on_success 时，可在传输后继续使用它。
从 `vertx_rs::stream` 导入 `pipe_to`、`pipe_to_with_options`、`PipeOptions` 和 `PipeError`。两端使用相同的错误类型 `E`，可用 `map_err` 或 `sink_map_err` 统一。返回 `PipeError<E>`，按 `Transfer`、`Close` 或 `TransferAndClose` 分类。`E = VertxError` 时可以用 `?` 转回框架错误。

## 向 EventBus 逐条发送

每次等当前消息入队后再从流里取下一条。邮箱满时，`send().await` 让出执行权，背压沿循环传回上游。

```rust
use futures::StreamExt;
use vertx_rs::{eventbus::EventBus, eventbus::MessageAddress, Result};

const UPDATES: MessageAddress<u32> = MessageAddress::new("updates");

async fn send_updates(event_bus: &EventBus) -> Result<()> {
    let mut updates = futures::stream::iter([1, 2, 3]);
    while let Some(value) = updates.next().await {
        event_bus.send(&UPDATES, value).await?;
    }
    Ok(())
}
```

用 `Message::into_parts` 取出消息体和 headers，再用 `sender.send_with_options(body, options).await?` 转发，在 `DeliveryOptions` 中设置要保留的 headers。手动接收用 `consumer(&UPDATES)?.queue_capacity(capacity).receiver()?` 并在原 Context 中逐次 `recv().await`。回调消费也用 `queue_capacity(capacity)` 设置邮箱容量，再调用 `register(handler)`。 [手动接收](eventbus.md#手动接收) · [EventBus 发送](eventbus.md#固定消息地址) · [邮箱背压示例](examples.md#邮箱满了怎么办)

## 相关主题

[EventBus](eventbus.md)、[生命周期与关闭](lifecycle.md)。
