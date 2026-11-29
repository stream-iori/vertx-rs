# EventBus

[返回文档索引](index.md)

`EventBus` 负责注册和投递。发送方和消费者共享同一个地址声明。`MessageAddress<T>` 声明单向消息体，`RequestAddress<Req, Resp>` 声明请求体和回复体。

```text
send / try_send / publish → 订阅队列 → Envelope<T>
request                  → 订阅队列 → IncomingRequest<Req, Resp>
   ↑                                         │
   └────────────── reply(Resp) ──────────────┘
```

| `EventBus` 方法 | 地址参数 | 职责 |
|---|---|---|
| `consumer` | `&MessageAddress<T>` 或 `&RequestAddress<Req, Resp>` | 注册消费者，分别返回 `Consumer<T>` 或 `RequestConsumer<Req, Resp>` |
| `send` | `&MessageAddress<T>` | 轮询选择一个消费者，等待队列空位。成功表示入队 |
| `try_send` | `&MessageAddress<T>` | 立即尝试入队，可返回 `QueueFull`、`ChannelClosed` 或 `NoConsumer` |
| `publish` | `&MessageAddress<T>` | 向所有订阅者尝试投递，返回 `PublishReport { enqueued, dropped }` |
| `sink` | `&MessageAddress<T>` | 创建绑定地址的 `MessageSink<T>`，实现 `futures::Sink` |
| `request` | `&RequestAddress<Req, Resp>` | 轮询选择一个消费者并等待回复体 |
| `request_message` | `&RequestAddress<Req, Resp>` | 等待包括回复体和 headers 的 `Response<Resp>` |

以上方法的 `_with` 版本显式传入配置。注册用 `ConsumerOptions` 设置容量，范围为 `1..=Semaphore::MAX_PERMITS`，默认 256。发送、广播、Sink 和回复用 `DeliveryOptions` 设置 headers。请求用 `RequestOptions`，默认 30 秒，超时覆盖入队和等待回复。

`Consumer` 和 `RequestConsumer` 都可以用 `recv` 或 `Stream` 拉取，订阅异常回调也设在这两个句柄上。收到消息后，用 `processing().run(...)` 隔离单条消息的异常。
Headers 按插入顺序保存，键大小写敏感且可重复。`get` 返回第一个值的 `&str`，`get_all` 遍历所有匹配的值。

## 固定消息地址

```rust
use vertx_rs::MessageAddress;

const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
```

发布者调用 `bus.publish(&HEARTBEAT, tick)`，订阅者用 `bus.consumer(&HEARTBEAT)`。`send` 等队列空位，`try_send` 立即返回，`sink` 为流提供发送端。
`recv()` 取得 `Envelope<u32>`，可用 `into_parts()` 取出消息体和 headers。
广播取得队列许可后才克隆消息体。`enqueued` 统计入队数，`dropped` 统计满队列或入队前注销的目标。无订阅者时两个计数都是零。关闭诊断时仍可读取报告。 [类型化心跳](examples.md#timers定时广播) · [满队列示例](examples.md#bounded_mailbox确定性观察满队列)

## 固定请求地址

```rust
use vertx_rs::RequestAddress;

const LOOKUP: RequestAddress<u64, String> = RequestAddress::new("lookup");
```

调用方用 `bus.request(&LOOKUP, id).await` 获取 `String`，需要响应 headers 时用 `bus.request_message(&LOOKUP, id).await` 获取 `Response<String>`，可用 `into_parts()` 取出两者。
服务端用 `bus.consumer(&LOOKUP)?` 取得 `RequestConsumer`，通过 `recv().await?` 或 `Stream` 读取 `IncomingRequest<u64, String>`。
`reply`、`reply_with` 和 `fail` 消耗请求的回复能力。需要把回复交给其他任务时，`into_parts()` 可拆出请求体、headers 和 `TypedReplyHandle<String>`。
请求取消或超时后，已入队的请求仍可被消费。迟到的回复返回 `ReplyClosed`。

应用可以在 TCP 连接边界分帧和编解码，把解码后的类型交给 EventBus。应用也可以用 `Vec<u8>` 声明字节协议，在消费时校验字节内容。 [TCP 分帧示例](examples.md#tcp_framed_request-tcp-分帧与类型化请求) · [字节消息示例](examples.md#eventbus_codec-字节编解码)

## 运行时地址名与类型检查

地址名可以来自配置。用同一个构造方法借用 `&str`，并声明消息协议。注册后的消费者和 `MessageSink` 各自持有地址名。

```rust
use vertx_rs::{EventBus, RequestAddress, Result};

async fn lookup(bus: &EventBus, configured_name: &str, id: u64) -> Result<String> {
    let address = RequestAddress::<u64, String>::new(configured_name);
    bus.request(&address, id).await
}
```

| 检查时机 | 约束 |
|---|---|
| 编译期 | 地址约束消息体、回复体和投递方法。只有 `IncomingRequest` 及其一次性句柄提供回复方法 |
| 运行时 | 同一实例的首个存活订阅确定该地址名的协议。独立声明的同名地址发生协议或类型冲突时，注册或投递返回 `TypeMismatch`。最后一个订阅注销后允许重绑 |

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
        let mut inbox = bus.consumer(&DOUBLE)?;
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
- 受管消费者记录所属 Context 的 ID，并弱引用作用域。保留消费者时，实例仍可关闭并回收执行器。取消后，`recv()` 或 Stream 最多返回一次终止错误，后续读取结束。
- 注册受管消费者时，在同一次准入内写入路由和作用域登记。进入 Stopping 后拒绝新订阅。
- 停止部署会清除该部署及其直接子部署拥有的订阅。关闭 EventBus 清除所有路由，包括框架外的注册。发送始终按地址查表。
- 丢弃消费者时按地址和订阅 ID 注销单条记录。每次移除都和路由更新原子进行，移除地址下最后一个订阅时同时清除轮询状态。
- 注销先在路由锁内标记失活、移除目标并更新计数，再释放相关注册表锁，取消并释放 sender；Waker 可重入路由。

## 相关主题

[Stream、Sink 与背压传输](streams.md) · [生命周期与关闭](lifecycle.md) · [异常路由](diagnostics.md#异常路由)。
