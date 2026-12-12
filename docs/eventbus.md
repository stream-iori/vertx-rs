# EventBus

[返回文档索引](index.md)

`EventBus` 负责注册和投递。发送方和消费者共享同一个地址声明。已知通信双方时，直接用 Tokio 的 `mpsc` 传工作、`oneshot` 等一次结果、`watch` 观察最新状态。需要按地址路由、随部署注销、统一诊断或请求超时时用 EventBus。

```text
send / try_send / publish → 有界邮箱 → subscribe → recv → Envelope<T>
                               └────→ handler / handler_local
request → 有界邮箱 → serve → recv → Request<Q,R> → Reply<R>
              ├───→ request_consumer → handler → reply / fail
              └───→ respond → Q → Future<Output = R> → 自动回复
```

根目录导出 `EventBus`、`MessageAddress` 和 `RequestAddress`，其余消息、接收器、配置和错误从 `vertx_rs::eventbus` 导入。

| 入口 | 参数和效果 |
|---|---|
| `subscribe` / `serve` | 当前 Context 立即注册，返回单读者 `Receiver`。对应的 `_with` 直接接收容量 |
| `consumer` / `request_consumer` | 先创建配置，调用 `handler` 或 `handler_local` 才注册。配置版本传 `ConsumerOptions` |
| `respond` / `respond_local` | 自动回复，配置版本为 `respond_with` / `respond_local_with` |
| `sender` | 返回拥有地址的 `eventbus::Sender<T>`，可克隆并在循环中复用 |
| `send` / `try_send` / `publish` | 单播等待容量、立即尝试单播、尽力广播 |
| `request` / `request_message` | 分别返回正文或带 headers 的 `ResponseMessage` |

`ConsumerOptions` 设置邮箱容量。容量范围为 `1..=Semaphore::MAX_PERMITS`，默认 256 条。发送、广播和回复用 `DeliveryOptions` 设置 headers。请求用 `RequestOptions`，默认 30 秒，超时覆盖入队和等待回复。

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

`try_send` 同步尝试一次，无空位时立即返回 `TrySendError::Full(body)`。其余错误为 `NoConsumer`、`TypeMismatch` 和 `Closed`，均可用 `into_inner()` 取回原值。本次不会改投下一个订阅。

广播取得队列许可后才克隆消息体。`enqueued` 统计入队数，`dropped` 统计满队列或入队前注销的目标。无订阅者时两个计数都是零。关闭诊断时仍可读取报告。 [类型化心跳](examples.md#timers定时广播) · [满队列示例](examples.md#bounded_mailbox确定性观察满队列)

## 重复发送

```rust
use vertx_rs::{EventBus, MessageAddress, Result};

async fn submit(bus: &EventBus, configured: &str) -> Result<()> {
    let sender = bus.sender(&MessageAddress::<u32>::new(configured));
    for n in 0..100 {
        sender.send(n).await?;
    }
    Ok(())
}
```

- 单次发送可直接用 `bus.send`。循环发送时还可保存 `Sender<T>`，支持 `send`、`send_with`、`try_send`。它拥有地址名，创建时可以没有订阅者。投递时才报告无消费者或类型冲突。
- 普通发送缓存当前线程最近一次的单订阅路由，按实例、地址内容和协议校验。预绑定发送者还会记住创建时的单个目标。两处只存弱引用，注销后可以释放队列并重绑。新订阅加入时撤销独占标记，多订阅共用一个轮询游标。
- 发送 Future 首次轮询时选定目标。先尝试借用空位，满时进入 Tokio 的有界等待队列。等待期间目标失效会返回错误。发送成功只确认入队。反复调用 `try_send` 不会主动让出执行权，热循环宜用 `send().await`。
- 空 headers 且未采样、发送方没有日志订阅器时，队列只存正文和一个空的元数据指针。携带 headers、命中采样或传播日志上下文时按需分配元数据。计时和导出见[事件总线观测](diagnostics.md#事件总线观测)。

## 固定请求地址

```rust
use vertx_rs::RequestAddress;

const LOOKUP: RequestAddress<u64, String> = RequestAddress::new("lookup");
```

调用方用 `bus.request(&LOOKUP, id).await` 获取 `String`，需要响应 headers 时用 `bus.request_message(&LOOKUP, id).await` 获取 `ResponseMessage<String>`，可用 `into_parts()` 取出两者。
服务端用 `bus.request_consumer(&LOOKUP)?.handler(...)` 注册并启动任务，处理器收到 `Request<u64, String>`。用 `reply` 回复正文，`reply_with` 附带 headers，`fail` 返回业务拒绝。
用 `into_parts()` 可以把一次性 `Reply` 转交给其他任务。请求取消或超时后，已入队的请求仍可被消费，迟到的回复返回 `ReplyClosed`。

简单服务用 `bus.respond(&LOOKUP, |id| async move { id.to_string() })?`。若回复类型是业务的 `Result<T, E>`，请求返回外层框架结果和内层业务结果。回调发生 panic 仍走单条异常隔离。自动回复遇到请求方离开时记入诊断，继续处理下一条。[类型化服务](../examples/typed_service.rs)

串行处理器请求选中自身时，等待容量前返回 `WouldDeadlock`，请求不会入队。同一 Context 的其他订阅可以继续工作。并发处理器有空闲名额时可以嵌套请求，同一订阅的所有名额相互等待或跨地址循环仍可能超时。避免循环依赖。

## 字节协议

进程内的单播和请求直接移动类型化的 Rust 值。业务在投递前或收到回复后用 `From`、`TryFrom` 转换。如果转换也有时间预算，在外层用 `timeout_at` 包住整个操作。

可选的 [vertx-rs-codec](../adapters/codec/README.md) 通过 `RequestAdapter::new(&bus, address)` 选择默认 codec，支持 `Vec<u8>`、UTF-8 字符串和四字节大端 `u32`。自定义协议实现 `Codec<T>`，用 `RequestAdapter::with_codecs` 传入请求及回复 codec。解码失败在投递前返回。TCP 分帧由连接层负责。[报价示例](../adapters/codec/examples/eventbus_codec.rs) · [分帧示例](../adapters/codec/examples/tcp_framed_request.rs)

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
| 编译期 | 地址约束消息体、回复体和投递方法。只有 `Request` 及其一次性句柄提供回复方法 |
| 运行时 | 同一实例的首个存活订阅确定该地址名的协议。独立声明的同名地址发生协议或类型冲突时，注册或投递返回 `TypeMismatch`。最后一个订阅注销后允许重绑 |

## 手动接收

```rust
let mut inbox = vx.event_bus().subscribe(&HEARTBEAT)?;
vx.spawn(async move {
    while let Some((msg, trace)) = inbox.recv_traced().await? {
        trace.instrument(async move { println!("{}", msg.into_body()) }).await;
    }
    Ok(())
})?;
```

- 在 `start` 注册，随后可移动到同一逻辑 Context 的任务。每次轮询都检查归属，裸 Tokio 任务或其他 Context 得到 `ContextMismatch`，队列保持原样。线程相同也不能替代 Context。
- `recv().await` 返回 `Result<Option<M>>`，可放进 `select!`，取消挂起的等待不消费消息。接收端关闭后返回 `None`。处理错误和 panic 由调用方任务处理。需要传播消息追踪时用 `recv_traced` 配合 `instrument`。
- `close()`、丢弃 Receiver 或停止作用域会摘路由、唤醒等待者、丢弃缓冲消息。外部仍持有 Receiver 也会清理。部署停止会等待已提交的发送释放队列。已取走的消息由调用方负责。
- 框架用最近一次轮询接收的任务判断自等待。转交到另一任务后，由新任务首次轮询更新记录。尚未轮询时无法识别自等待。需要共享一份可变状态时，让一个任务在循环内收消息。[计数器](../examples/counter.rs) · [多事件循环](../examples/supervisor.rs)

## 消费循环

在 `start` 里用 `consumer` 或 `request_consumer` 创建配置，再用 `handler` 或 `handler_local` 注册回调。框架在订阅所属的 Context 上调用回调并轮询它返回的 Future。同一个地址可以同时注册同步和异步回调。

| 回调返回值 | 处理完成的时机 |
|---|---|
| `Result<()>` | 回调返回时完成 |
| `Future<Output = Result<()>>` | Future 完成时。等待期间其他消息可按在途上限启动 |

`handler` 要求回调和 Future 为 `Send + 'static`。`handler_local` 允许在所属 EventLoop 上跨 await 持有 `Rc` 等本地状态。两个注册方法都返回 `Result<Subscription>`，注册成功后即可投递。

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

手动回复和处理完成是两个事件。请求方等待回复。处理器返回的错误和 unwind panic 走订阅、部署或实例的异常回调，随后继续消费。处理器等待子任务时返回的 `TaskCancelled` 也按单条消息失败上报，订阅继续消费。发生异常时，若回复句柄随消息释放，请求方收到 `ReplyClosed`。每条消息的处理 span 覆盖回调、Future 的轮询和析构。 [异常路由](diagnostics.md#异常路由) · [延迟回复示例](examples.md#deferred_reply定时延迟回复)

### 邮箱与在途处理

邮箱容量限制等待或预留的消息数，`with_max_in_flight(n)` 单独限制每个订阅的在途处理数量。默认每个订阅逐条完成，设置大于 1 的上限可显式并发。消息按出队顺序启动，完成和回复顺序可以不同。达到在途上限时继续保留邮箱消息，邮箱满后向发送方施加背压。

同步处理器在取出消息后直接调用。串行异步处理器直接等待本条 Future，注销时先释放缓冲请求，再等正在运行的回调。只有显式并发的异步处理器才维护多个在途 Future。三种路径都隔离单条业务异常，并在回调、轮询和析构期间恢复发送方的日志上下文。

回调可以把同步计算交给 Worker 池。若同一个 Context 提交多份 blocking 工作，`execute_blocking` 使它们排队，`execute_blocking_with(f, false)` 允许它们在可用的 Worker 上并行。 [满队列示例](examples.md#bounded_mailbox确定性观察满队列) · [Worker 调度](worker-and-futures.md)

## 归属与竞态

应用和 Verticle 都用 `vertx.event_bus()` 获取同一实例的路由句柄。注册回调时订阅加入路由，并按当时的 Context 确定归属。

| 启动回调的位置 | 归属或结果 |
|---|---|
| 同实例的部署任务 | 当前部署 |
| 同实例的实例级任务 | 实例 |
| 框架外、裸 Tokio 任务或其他实例 | 返回 `ContextMismatch` |
| Worker 上的 `handler_local` | 返回 `ContextMismatch` |

在 Verticle 的 `start` 中注册消费者，应用侧用 `deploy(...).await?` 确认注册完成，再发送第一条消息。调用某个业务可复用同一地址，由 `send` 或 `request` 轮询选择一个消费者。需要命中指定实例时，为它配置独立地址，例如 `inventory.warehouse-42`，调用方按同一名称构造类型化地址。该实例完成停止且地址无其他消费者时，新请求得到 `NoConsumer`。 [外部派发示例](examples.md#external_dispatch-外部派发)

- 丢弃 `Subscription` 后，订阅继续由所属作用域管理。调用 `unregister()` 当场摘路由，清掉排队消息，并等已开始的回调收尾和状态析构。清理成功返回 `Ok(())`。
- `closed()` 可独立观察最终结果，重复等待得到同一结果。回调可以发起自身注销，但在自身任务里等待返回 `WouldDeadlock`。
- 作用域停止时，协作退出返回 `DeploymentTerminated` 或 `VertxClosed`。排空超时后的强制中止返回 `TaskCancelled`。已经开始的注销若正常收尾，仍返回 `Ok(())`。
- 框架在同一次作用域准入中登记地址、订阅 ID 和路由。作用域开始停止后拒绝新订阅。
- 注销时先在路由锁内标记失活、移除目标并更新计数，随后在锁外取消并释放 sender。最后一个订阅注销时一并移除该地址的轮询状态。

## 相关主题

[Stream、Sink 与背压传输](streams.md) · [生命周期与关闭](lifecycle.md) · [异常路由](diagnostics.md#异常路由)。
