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
| MessageSink 就绪 | 首次 poll_ready 轮询选定消费者；Pending 后保持同一目标及排队位置，Ready 保留一个许可；重复 poll 不重复预留 |
| MessageSink 提交 | start_send 前再次检查目标存活；注销/关闭后不能复用缓存许可；支持 !Unpin 消息 |
| MessageSink flush | 确认已经入队，不等待业务处理完成；未使用的 readiness 许可保持到提交、close 或 Drop |
| MessageSink close/Drop | 仅结束当前适配器并释放排队/许可，不关闭共享地址或其他生产者 |
| pipe_to / pipe_to_with | 跟随调用方的 Future，支持 !Send 和 !Unpin。可用 `Deployment::spawn` 向指定部署提交 Send 传输，或在当前 EventLoop Context 中用 `spawn_local` 提交本地传输 |
| 正常结束 | 始终等待 flush；PipeOptions.end_on_success 默认 true，随后等待 close |
| Result 失败 | PipeOptions.end_on_failure 默认 true，尝试 close；主错误与 close 错误同时保留在 LifecycleFailed |
| abort/timeout/Drop/panic | 释放尚未提交的元素和许可；不能异步 close，也不撤回已入队消息；panic 遵循调用方执行器处理 |

通用 pipe 每提交 64 个元素主动让出一次执行权，避免连续 Ready 的自定义流独占线程。
这不提供全局公平性、字节预算或吞吐保证。调用方借用 sink 并关闭 end_on_success 时，可在传输后继续使用它。
`bus.sink(&address)` 用 `MessageAddress<T>` 创建单向发送端。`Envelope::into_body` 只取消息体，转发 headers 时在发送端显式设置。
`sink_with` 和 `send_with` 的 `DeliveryOptions` 用来设置 headers。要限制排队时间，可以在调用处包裹 `tokio::time::timeout`。
`pipe_to(source, bus.sink(&address)?)` 把通用 Stream 的元素发送到 EventBus，队列满时向上游传递背压。接收端用 `handler`，通过 `ConsumerOptions` 设置邮箱容量和在途处理数。 [pipeline](examples.md#pipeline配置多实例与背压)

接入第三方流或 sink 时，先把错误转换为 `VertxError`。流用 `futures::TryStreamExt::map_err`，sink 用 `futures::SinkExt::sink_map_err`，转换后的两端可直接传给 `pipe_to`。

## 相关主题

[EventBus](eventbus.md)、[生命周期与关闭](lifecycle.md)。
