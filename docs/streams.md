# Stream、Sink 与背压传输

[返回文档索引](index.md)

```text
Stream<Result<T>> → 最多暂存一个元素 → Sink::poll_ready → start_send
                        ↑                    │
                        └──── Pending 时停止拉取 ┘
EOF → 等待 flush → 默认等待 close → 返回结果
失败 → 默认等待 close → 保留主错误与清理错误
```

| 环节 | 约定 |
|---|---|
| pipe_to / pipe_to_with | 跟随调用方的 Future，支持 !Send 和 !Unpin。可在 Verticle 的生命周期方法或异步 `handler` 中直接等待传输，也可在所属 EventLoop 用 `spawn_local` 启动本地传输 |
| 正常结束 | 始终等待 flush；PipeOptions.end_on_success 默认 true，随后等待 close |
| Result 失败 | PipeOptions.end_on_failure 默认 true，尝试 close；主错误与 close 错误同时保留在 LifecycleFailed |
| abort/timeout/Drop/panic | 释放尚未提交的元素和许可；不能异步 close，也不撤回已入队消息；panic 遵循调用方执行器处理 |

通用 pipe 每提交 64 个元素主动让出一次执行权，避免连续 Ready 的自定义流独占线程。
这不提供全局公平性、字节预算或吞吐保证。调用方借用 sink 并关闭 end_on_success 时，可在传输后继续使用它。
接入第三方流或 sink 时，先把错误转换为 `VertxError`。流用 `futures::TryStreamExt::map_err`，sink 用 `futures::SinkExt::sink_map_err`，转换后的两端可直接传给 `pipe_to`。

## 向 EventBus 逐条发送

每次等当前消息入队后再从流里取下一条。邮箱满时，`send().await` 让出执行权，背压沿循环传回上游。

```rust
use futures::StreamExt;
use vertx_rs::{EventBus, MessageAddress, Result};

const UPDATES: MessageAddress<u32> = MessageAddress::new("updates");

async fn send_updates(bus: &EventBus) -> Result<()> {
    let mut updates = futures::stream::iter([1, 2, 3]);
    while let Some(value) = updates.next().await {
        bus.send(&UPDATES, value).await?;
    }
    Ok(())
}
```

用 `Envelope::into_parts` 取出消息体和 headers，再通过 `send_with` 的 `DeliveryOptions` 显式设置要转发的 headers。手动接收用 `subscribe_with(&UPDATES, capacity)` 并在原 Context 中逐次 `recv().await`。受管 Handler 通过 `eventbus::ConsumerOptions` 设置邮箱容量。 [手动接收](eventbus.md#手动接收) · [EventBus 发送](eventbus.md#固定消息地址) · [pipeline](examples.md#pipeline配置多实例与背压)

## 相关主题

[EventBus](eventbus.md)、[生命周期与关闭](lifecycle.md)。
