# EventBus

[返回文档索引](index.md)

`eventbus.rs` 导出消息类型。`bus.rs` 按消费者注册时的执行位置确定作用域。
地址路由、投递、消费和队列各自在对应子模块实现。
`EventBus` 负责注册和投递。地址参数决定路由和类型约束。固定消息地址使用 `MessageAddress<T>`，固定请求地址使用 `RequestAddress<Req, Resp>`，运行时决定地址时可传 `&str` 或 `&String`。

```text
address → Route { protocol, subscribers, round-robin cursor }
                       ↓
             每消费者 mpsc 队列，默认容量 256，可单独配置
                       ↓
                 Envelope<T>
                       ↓ 可选
             oneshot<Result<ErasedEnvelope>> → Response<R>
```

| `EventBus` 方法 | 地址参数 | 职责 |
|---|---|---|
| `consumer` | 字符串或 `&MessageAddress<T>` | 注册 `Consumer<T>`，接收 `Envelope<T>` |
| `request_consumer` | `&RequestAddress<Req, Resp>` | 注册 `RequestConsumer<Req, Resp>`，接收只能回复 `Resp` 的 `IncomingRequest` |
| `send` | 字符串或 `&MessageAddress<T>` | 轮询选择一个消费者，等待队列空位。成功表示入队 |
| `try_send` | 字符串或 `&MessageAddress<T>` | 立即尝试入队，可返回 `QueueFull`、`ChannelClosed` 或 `NoConsumer` |
| `publish` | 字符串或 `&MessageAddress<T>` | 尽力广播，返回本次的 `PublishReport { enqueued, dropped }` |
| `sink` | 字符串或 `&MessageAddress<T>` | 创建绑定地址的 `MessageSink<T>`，实现 `futures::Sink` |
| `request` | 字符串或 `&RequestAddress<Req, Resp>` | 发起请求并返回回复体 |
| `request_message` | 字符串或 `&RequestAddress<Req, Resp>` | 发起请求并返回带回复体和 headers 的 `Response<R>` |

以上方法的 `_with` 版本显式传入配置。注册用 `ConsumerOptions` 设置容量，范围为 `1..=Semaphore::MAX_PERMITS`，默认 256。发送、广播、Sink 和回复用 `DeliveryOptions` 设置 headers。请求用 `RequestOptions`，默认 30 秒，超时覆盖入队和等待回复。

`Consumer` 和 `RequestConsumer` 通过 `recv` 或 `Stream` 读取消息，订阅异常回调也设在这两个句柄上。收到消息后，用 `processing().run(...)` 隔离单条消息的异常，用 `reply`、`reply_with` 或 `fail` 响应，也可以用 `into_parts` 拆出回复句柄交给其他任务。
请求取消或超时后，已入队的消息仍可被消费。迟到 reply 返回 `ReplyClosed`。
Headers 按插入顺序保存，键大小写敏感且可重复。`get` 返回第一个值的 `&str`，`get_all` 遍历所有匹配的值。

## 固定消息地址

```rust
use vertx_rs::MessageAddress;

const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
```

发布者调用 `bus.publish(&HEARTBEAT, tick)`，订阅者用 `bus.consumer(&HEARTBEAT)`。`send` 等队列空位，`try_send` 立即返回，`sink` 为流提供发送端。
广播取得队列许可后才克隆消息体。报告按本次选中的消费者统计，`enqueued` 表示入队，`dropped` 包括满队列与入队前注销的目标。无订阅者时两个计数都是零。关闭诊断时仍可读取每次广播的报告。
这些入口共享按字符串地址建立的路由，独立声明的类型冲突会返回 `TypeMismatch`。 [类型化心跳](examples.md#timers定时广播) · [满队列示例](examples.md#bounded_mailbox确定性观察满队列)

## 固定请求地址

```rust
use vertx_rs::RequestAddress;

const LOOKUP: RequestAddress<u64, String> = RequestAddress::new("lookup");
```

调用方用 `bus.request(&LOOKUP, id).await` 获取 `String`，需要响应 headers 时用 `bus.request_message(&LOOKUP, id).await` 获取 `Response<String>`，可用 `into_parts()` 取出两者。
服务端用 `bus.request_consumer(&LOOKUP)?` 取得 `RequestConsumer`，通过 `recv().await?` 或 `Stream` 读取 `IncomingRequest<u64, String>`。
`reply` 消耗请求并接受 `String`。需要延迟回复时，`into_parts` 可拆出保留同一类型约束的 `TypedReplyHandle<String>`。

首个存活的订阅确定地址协议。普通消息协议记录消息体类型，固定请求协议同时记录请求和回复类型。
在同一实例中，活跃地址收到另一种协议，或请求与回复类型和已登记的协议冲突时，注册或入队会返回 `TypeMismatch`。
最后一个订阅注销后可以重新绑定地址。队列和请求超时使用同一套规则，等待超时后已入队的消息仍可被消费。

应用可以在 TCP 连接边界分帧和编解码，把解码后的类型交给 EventBus。已有字节数据也可以直接用 `Vec<u8>` 投递。 [TCP 分帧示例](examples.md#tcp_framed_request-tcp-分帧与类型化请求) · [字节消息示例](examples.md#eventbus_codec-字节编解码)

## 消费循环

在 `start` 中先注册订阅，再把它移进受管任务。`start` 返回成功时，其他部署已能投递消息。
循环每次等上一条处理完成才读取下一条，可以直接使用任务里的 `mut` 局部变量。

```rust
use vertx_rs::{RequestAddress, Result, Verticle, Vertx, VertxError};

const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");

struct Service;
impl Verticle for Service {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let bus = vertx.event_bus();
        let mut inbox = bus.request_consumer(&DOUBLE)?;
        inbox.set_exception_handler(|error| eprintln!("{error}"));
        vertx.spawn_local(async move {
            while let Some(request) = inbox.recv().await? {
                request.processing().run(async move {
                    let replied = match request.body().checked_mul(2) {
                        Some(value) => request.reply(value),
                        None => request.fail(400, "value is too large"),
                    };
                    match replied {
                        Err(VertxError::ReplyClosed) => Ok(()),
                        result => result,
                    }
                }).await?;
            }
            Ok(())
        })?;
        Ok(())
    }
}
```

- 普通 Verticle 用 `vertx.spawn_local(...)`，可持有 `Rc` 和其他 `!Send` 状态。Worker Verticle 用 `vertx.run_on_context(...)`，由编译器检查闭包、Future 和结果可跨线程移动。
- `processing()` 可在移走完整消息前取得。它的 `run()` 在本实例的受管执行中恢复消息追踪，把本条的 `Err` 或 unwind panic 交给订阅、部署或实例中第一个已配置的回调，随后返回 `Ok(())`。
- 订阅回调在取出消息时确定。设置、清除只影响之后取出的消息。部署和实例回调在报告时查找。`run()` 会返回作用域准入、执行位置错误及正常取消。
- 可直接在循环里处理消息。此时 `?` 会退出循环，普通任务边界报告失败，订阅随任务释放。需要让循环继续时，可在循环里处理结果，或使用 `processing().run(...)`。
- 成功调用 `fail` 会把业务失败交给请求方。对已经超时的请求，迟到的 `reply` 或 `fail` 会返回 `ReplyClosed`。在本条处理结束后继续接收下一条。 [超时示例](examples.md#request_timeout超时和迟到回复)

## 归属与竞态

应用和 Verticle 都用 `vertx.event_bus()` 克隆同一实例的路由句柄。注册时决定消费者的归属，发送按地址查表。实例关闭后，新取或已持有的句柄都会在执行操作时拒绝准入。

| 注册位置 | 归属 |
|---|---|
| 同实例的部署任务 | 当前部署 |
| 同实例的实例级任务 | 实例 |
| 框架外、裸 Tokio 任务或其他实例 | 目标实例路由 |

- `recv` 和 `Stream` 可以在框架外使用。把消费者移进其他任务后，订阅仍按注册时的作用域注销。
- 丢弃消费任务的 `TaskHandle` 会分离等待者。任务持有订阅时，调用 `abort()` 再等待该句柄，可以确认当前处理 Future 已析构、订阅已注销。取消在执行器取得控制权后生效。
- EventBus 路由表拥有订阅和队列。受管消费者在作用域登记地址和注册 ID，生命周期可以按登记准确注销。
- 受管 `Consumer` 记录所属 Context 的 ID，并弱引用作用域。保留消费者时，实例仍可关闭并回收执行器。取消后，`recv()` 或 Stream 最多返回一次终止错误，后续读取结束。
- 注册受管消费者时，在同一次准入内写入路由和作用域登记。进入 Stopping 后拒绝新订阅。
- 停止部署会清除该部署及其子树分别拥有的订阅。关闭 EventBus 清除所有路由，包括框架外的注册。发送始终按地址查表。
- Consumer Drop 按地址和订阅 ID 注销单条记录。每次移除都和路由更新原子进行，移除地址下最后一个订阅时同时清除轮询状态。
- 注销先在路由锁内标记失活、移除目标并更新计数，再释放相关注册表锁，取消并释放 sender；Waker 可重入路由。

## 相关主题

[Stream、Sink 与背压传输](streams.md) · [生命周期与关闭](lifecycle.md) · [异常路由](diagnostics.md#异常路由)。
