# EventBus

[返回文档索引](index.md)

`eventbus.rs` 导出消息类型。`bus.rs` 按消费者注册时的执行位置确定作用域。
地址路由、投递、消费和队列各自在对应子模块实现。

```text
address → Route { protocol, subscribers, round-robin cursor }
                       ↓
             每消费者 mpsc 队列，默认容量 256，可单独配置
                       ↓
                 Envelope<T>
                       ↓ 可选
             oneshot<Result<ErasedEnvelope>>
```

| API | 行为 |
|---|---|
| consumer<T> | 同地址存活消费者类型必须一致；冲突在注册时返回 TypeMismatch |
| consumer_with<T> | ConsumerOptions 配置消息数量上限；容量必须在 1..=Semaphore::MAX_PERMITS 内 |
| `Consumer::recv` / `Stream` | `recv` 返回 `Result<Option<Envelope<T>>>`，`Stream` 的 `Item` 为 `Result<Envelope<T>>` |
| send / send_with | 轮询选择一个消费者；等待该队列空位；成功表示入队 |
| try_send | 不等待；区分 QueueFull、ChannelClosed、NoConsumer |
| publish | 向所有消费者尝试取得许可，成功后才 Clone；满队列丢弃该次投递并记录丢弃数 |
| sink / sink_with | 地址绑定的 MessageSink<T>，实现 futures::Sink；后者配置固定 headers |
| request / request_with | 返回响应体；默认 30 秒；一个 deadline 覆盖入队和回复 |
| request_message / request_message_with | 返回完整响应 Envelope，可读取响应 headers |
| `MessageAddress<T>` | 用同一个声明约束发送、广播、消费和 Sink 的消息体类型 |
| RequestAddress<Req, Resp> | 共享固定地址及请求和回复类型。通过地址本身请求和订阅 |
| `Consumer::set_exception_handler` / `clear_exception_handler` | 设置或清除该订阅的异常回调，`RequestConsumer` 提供相同入口 |
| `message.processing().run(future)` | 应用选择按消息隔离错误和 panic，恢复发送方追踪 |
| reply / reply_with | 一次性响应，后者支持响应 headers |
| fail(code, message) | 返回 RecipientFailure |
| into_parts | 拆出 body、Headers 和可跨任务移动的 ReplyHandle |

`DeliveryOptions` 给发送、广播、Sink 和回复配置 headers。请求用 `RequestOptions`，其中 timeout 覆盖入队和回复等待。
请求取消或超时后，已入队的消息仍可被消费。迟到 reply 返回 `ReplyClosed`。
Headers 按插入顺序保存，键大小写敏感且可重复。`get` 返回第一个值的 `&str`，`get_all` 遍历所有匹配的值。

## 固定消息地址

```rust
use vertx_rs::MessageAddress;

const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
```

发布者调用 `HEARTBEAT.publish(&bus, tick)`，订阅者用 `HEARTBEAT.consumer(&bus)`。`send` 等队列空位，`try_send` 立即返回，`sink` 为流提供发送端。
广播要求消息体实现 `Clone`。这些入口共享按字符串地址建立的路由，独立声明的类型冲突会返回 `TypeMismatch`。 [类型化心跳](examples.md#ping_pong请求与心跳广播)

## 固定请求地址

```rust
use vertx_rs::RequestAddress;

const LOOKUP: RequestAddress<u64, String> = RequestAddress::new("lookup");
```

调用方用 `LOOKUP.request(&bus, id).await` 获取 `String`，需要响应 headers 时用 `LOOKUP.request_message(&bus, id)`。
服务端用 `LOOKUP.consumer(&vertx.event_bus()?)?` 取得 `RequestConsumer`，通过 `recv().await?` 或 `Stream` 读取 `IncomingRequest<u64, String>`。
`reply` 消耗请求并接受 `String`。需要延迟回复时，`into_parts` 可拆出保留同一类型约束的 `TypedReplyHandle<String>`。

首个存活的订阅确定地址协议。普通字符串地址记录消息体类型，固定请求地址同时记录请求和回复类型。
在同一实例中，把同一个字符串用于两种入口，或者独立声明了不同请求或回复类型，都会在注册或入队前得到 `TypeMismatch`。
最后一个订阅注销后可以重新绑定地址。队列和请求超时使用同一套规则，等待超时后已入队的消息仍可被消费。

应用可以在 TCP 连接边界分帧和编解码，把解码后的类型交给 EventBus。已有字节数据也可以直接用 `Vec<u8>` 投递。 [TCP 分帧示例](examples.md#tcp_framed_request-tcp-分帧与类型化请求) · [字节消息示例](examples.md#eventbus_codec-字节编解码)

## 消费循环

在 `start` 中先注册订阅，再把它移进受管任务。`start` 返回成功时，其他部署已能投递消息。
循环每次等上一条处理完成才读取下一条，可以直接使用任务里的 `mut` 局部变量。

```rust
use vertx_rs::{RequestAddress, Result, Verticle, Vertx};

const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");

struct Service;
impl Verticle for Service {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let mut inbox = DOUBLE.consumer(&vertx.event_bus()?)?;
        inbox.set_exception_handler(|error| eprintln!("{error}"));
        vertx.spawn_local(async move {
            while let Some(request) = inbox.recv().await? {
                request.processing().run(async move {
                    let Some(value) = request.body().checked_mul(2) else {
                        return request.fail(400, "value is too large");
                    };
                    request.reply(value)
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
- 成功调用 `fail` 会把业务失败交给请求方。迟到的 `reply` 或 `fail` 会返回 `ReplyClosed`，应用可在消息 Future 内决定是否按异常上报。

## 归属与竞态

应用和 Verticle 都用 `vertx.event_bus()?` 获取同一实例的路由句柄。注册时决定消费者的归属，发送按地址查表。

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
