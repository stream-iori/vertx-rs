# EventBus

[返回文档索引](index.md)

`EventBus` 负责注册和投递。发送方和消费者共享同一个地址声明。`MessageAddress<T>` 声明单向消息体，`RequestAddress<Req, Resp>` 声明请求体和回复体。

```text
send / publish → 本地转换 → 邮箱 → handler(Envelope<T>)
request        → 本地转换 → 邮箱 → handler 或 processor(RequestMessage)
   ↑                                 │
   └──── 回复转换 ← 显式 reply 或 fail ───────┘
```

| `EventBus` 方法 | 地址参数 | 职责 |
|---|---|---|
| `consumer` | `&MessageAddress<T>` | 配置单向消费者，返回 `Consumer<Envelope<T>>` |
| `request_consumer` | `&RequestAddress<Req, Resp>` | 配置请求消费者，返回 `Consumer<RequestMessage<Req, Resp>>` |
| `send` | `&MessageAddress<T>` | 轮询选择一个消费者，异步等待入队 |
| `publish` | `&MessageAddress<T>` | 向所有订阅者尝试投递，返回 `PublishReport { enqueued, dropped }` |
| `request` | `&RequestAddress<Req, Resp>` | 轮询选择一个消费者并等待回复体 |
| `request_message` | `&RequestAddress<Req, Resp>` | 等待包括回复体和 headers 的 `ResponseMessage<Resp>` |

以上方法的 `_with` 版本显式传入配置。`ConsumerOptions` 设置邮箱容量。容量范围为 `1..=Semaphore::MAX_PERMITS`，默认 256 条。发送、广播和回复用 `DeliveryOptions` 设置 headers。请求用 `RequestOptions`，默认 30 秒，超时覆盖入队和等待回复。

Headers 按插入顺序保存，键大小写敏感且可重复。`get` 返回第一个值的 `&str`，`get_all` 遍历所有匹配的值。

## 固定消息地址

```rust
use vertx_rs::MessageAddress;

const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
```

用 `bus.send(&HEARTBEAT, tick).await?` 向一个订阅者发送，用 `bus.publish(&HEARTBEAT, tick)?` 广播。订阅者通过 `bus.consumer(&HEARTBEAT)?.handler(...)` 注册，处理器收到 `Envelope<u32>`，可用 `into_parts()` 取出消息体和 headers。

`send` 的 Future 在首次轮询时选定订阅者。邮箱满时，发送任务让出执行权，等待这个邮箱腾出空位。成功返回的 `Ok(())` 表示消息已入队。没有订阅者时返回 `NoConsumer`，地址协议不匹配时返回 `TypeMismatch`，选中的订阅在入队前失效时返回 `ChannelClosed`，实例关闭时返回 `VertxClosed`。

如果 `send` 或 `send_with` 选中的是正在调用它的订阅，能立即拿到空位就入队，拿不到就返回 `WouldDeadlock`。该订阅要等当前处理结束才能取下一条。即使同一地址还有其他订阅，本次发送也只针对已选中的邮箱。

调用方可用 `tokio::time::timeout(duration, bus.send(&HEARTBEAT, tick))` 限制等待时间。丢弃仍在等待的 Future 会释放排队位置。已入队的消息由订阅接管。

广播取得队列许可后才克隆消息体。`enqueued` 统计入队数，`dropped` 统计满队列或入队前注销的目标。无订阅者时两个计数都是零。关闭诊断时仍可读取报告。 [类型化心跳](examples.md#timers定时广播) · [满队列示例](examples.md#bounded_mailbox确定性观察满队列)

## 固定请求地址

```rust
use vertx_rs::RequestAddress;

const LOOKUP: RequestAddress<u64, String> = RequestAddress::new("lookup");
```

调用方用 `bus.request(&LOOKUP, id).await` 获取 `String`，需要响应 headers 时用 `bus.request_message(&LOOKUP, id).await` 获取 `ResponseMessage<String>`，可用 `into_parts()` 取出两者。
服务端用 `bus.request_consumer(&LOOKUP)?.handler(...)` 注册并启动任务，处理器收到 `RequestMessage<u64, String>`。用 `reply` 回复正文，`reply_with` 附带 headers，`fail` 返回业务拒绝。
用 `into_parts()` 可以把一次性 `TypedReplyHandle` 转交给其他任务。请求取消或超时后，已入队的请求仍可被消费，迟到的回复返回 `ReplyClosed`。

## 本地转换与字节协议

`LocalTransform` 消耗输入并返回接收方的类型。默认的 `Identity<T>` 直接 move。单向地址用 `with_transform`，请求地址用 `with_request_transform` 和 `with_reply_transform` 分别声明两个方向。同名路由按类型和转换标记检查完整协议。 [双向转换示例](examples.md#verticle_to_verticle两个部署之间的请求)

入站转换在调用方拿到邮箱许可后执行。广播从第一个可用邮箱取得许可后转换一次，向每个可投递邮箱克隆结果。转换失败时释放许可并向调用方返回错误。回复转换发生在调用方收到成功回复后，保留 headers。两次转换都在请求的同一段超时 Future 内运行。同步转换应尽快完成。

`RequestAdapter::builder(&bus, address).build()` 根据调用方的输入和输出类型选择默认 codec。内置 `Vec<u8>` 字节直通、`String` UTF-8 和 `u32` 四字节大端。`request_codec` 和 `reply_codec` 可分别覆盖，每侧有默认实现或显式配置即可构建。自定义格式实现 `Codec<T>`，常用格式可通过 `DefaultCodec` 注册为该 Rust 类型的编译期默认值。

适配器处理每次调用的解码、类型化请求和编码。请求解码失败会在投递前返回，业务失败原样传回调用方。TCP 分帧由连接处理层完成。 [批量报价示例](examples.md#eventbus_codec-批量商品报价) · [TCP 分帧示例](examples.md#tcp_framed_request-tcp-分帧与类型化请求)

## 运行时地址名与类型检查

地址名可以来自配置。用同一个构造方法借用 `&str`，并声明消息协议。消费者配置持有自己的地址名。

```rust
use vertx_rs::{EventBus, RequestAddress, Result};

async fn lookup(bus: &EventBus, configured_name: &str, id: u64) -> Result<String> {
    let address = RequestAddress::<u64, String>::new(configured_name);
    bus.request(&address, id).await
}
```

| 检查时机 | 约束 |
|---|---|
| 编译期 | 地址约束消息体、回复体和投递方法。只有 `RequestMessage` 及其一次性句柄提供回复方法 |
| 运行时 | 同一实例的首个存活订阅确定该地址名的协议。独立声明的同名地址发生协议或类型冲突时，注册或投递返回 `TypeMismatch`。最后一个订阅注销后允许重绑 |

## 消费循环

在 `start` 里用 `consumer` 或 `request_consumer` 创建配置，再注册同步或异步处理器。

| 入口 | 处理完成的时机 |
|---|---|
| `handler` / `handler_local` | 同步回调返回 `Result<()>`，随后可取下一条 |
| `processor` / `processor_local` | 关联 Future 返回 `Result<()>`，等待期间其他消息可启动 |

异步入口接受 `Processor<M>`，返回 Future 的函数和闭包也实现该 trait。对应的 `_local` 入口允许在所属 EventLoop 上跨 await 持有 `Rc` 等本地状态。普通入口要求处理器及其 Future 为 `Send + 'static`。注册方法返回 `Result<Subscription>`，注册成功后即可投递。

```rust
use vertx_rs::{RequestAddress, Result, Verticle, Vertx};

const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");

struct Service;
impl Verticle for Service {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        vertx.event_bus().request_consumer(&DOUBLE)?.handler(|request| {
            match request.body().checked_mul(2) {
                Some(value) => request.reply(value),
                None => request.fail(400, "value is too large"),
            }
        })?;
        Ok(())
    }
}
```

处理完成与发送回复是两个事件。请求方等待显式回复。处理器返回的错误和 unwind panic 走订阅、部署或实例的异常回调，随后继续消费。发生异常时，若回复句柄随消息释放，请求方收到 `ReplyClosed`。每条消息的处理 span 覆盖回调、Future 的轮询和析构。 [异常路由](diagnostics.md#异常路由) · [延迟回复示例](examples.md#deferred_reply定时延迟回复)

### 邮箱与在途处理

邮箱容量限制等待或预留的消息数，`with_max_in_flight(n)` 单独限制每个订阅的在途 processor Future 数量。默认上限为 16，设为 1 可逐条等待。消息按出队顺序启动，完成和回复顺序可以不同。达到在途上限时继续保留邮箱消息，邮箱满后向发送方施加背压。

回调可以把同步计算交给 Worker 池。若同一个 Context 提交多份 blocking 工作，`execute_blocking` 使它们排队，`execute_blocking_with(f, false)` 允许它们在可用的 Worker 上并行。 [满队列示例](examples.md#bounded_mailbox确定性观察满队列) · [Worker 调度](worker-and-futures.md)

## 归属与竞态

应用和 Verticle 都用 `vertx.event_bus()` 获取同一实例的路由句柄。注册回调时订阅加入路由，并按当时的 Context 确定归属。

| 启动回调的位置 | 归属或结果 |
|---|---|
| 同实例的部署任务 | 当前部署 |
| 同实例的实例级任务 | 实例 |
| 框架外、裸 Tokio 任务或其他实例 | 返回 `ContextMismatch` |
| Worker 上的 `handler_local` 或 `processor_local` | 返回 `ContextMismatch` |

在 Verticle 的 `start` 中注册消费者，应用侧用 `deploy(...).await?` 确认注册完成，再发送第一条消息。调用某个业务可复用同一地址，由 `send` 或 `request` 轮询选择一个消费者。需要命中指定实例时，为它配置独立地址，例如 `inventory.warehouse-42`，调用方按同一名称构造类型化地址。该实例完成停止且地址无其他消费者时，新请求得到 `NoConsumer`。 [外部派发示例](examples.md#external_dispatch-外部派发)

- 丢弃 `Subscription` 后，订阅继续由所属作用域管理。调用 `unregister()` 当场摘路由，清掉排队消息，并等已开始的回调收尾和状态析构。清理成功返回 `Ok(())`。
- `closed()` 可独立观察最终结果，重复等待得到同一结果。回调可以发起自身注销，但在自身任务里等待返回 `WouldDeadlock`。
- 作用域停止时，协作退出返回 `DeploymentTerminated` 或 `VertxClosed`。排空超时后的强制中止返回 `TaskCancelled`。已经开始的注销若正常收尾，仍返回 `Ok(())`。
- 框架在同一次作用域准入中登记地址、订阅 ID 和路由。作用域开始停止后拒绝新订阅。
- 注销时先在路由锁内标记失活、移除目标并更新计数，随后在锁外取消并释放 sender。最后一个订阅注销时一并移除该地址的轮询状态。

## 相关主题

[Stream、Sink 与背压传输](streams.md) · [生命周期与关闭](lifecycle.md) · [异常路由](diagnostics.md#异常路由)。
