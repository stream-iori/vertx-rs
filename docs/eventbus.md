# EventBus

[返回文档索引](index.md)

在 `EventLoopContext` 和 `WorkerContext` 上用 `ctx.event_bus()`，在应用中用 `vertx.event_bus()`。三个入口使用同一实例的路由表，句柄类型决定注册回调时的线程约束。所有通信类型都从 `vertx_rs::eventbus` 导入。

句柄可以跨线程发送消息。订阅归注册时的受管 Context 所有。比如在 Worker 的 `start` 中注册消费者，Worker 部署停止时会注销这个消费者，其他部署仍可使用总线。

## 先选通信方式

| 需求 | 发起方 | 接收方 |
|---|---|---|
| 交给一个订阅者 | `send(&NEWS, value).await?` 等待入队 | 一个订阅者收到 `Message<T>` |
| 广播给所有订阅者 | `publish(&NEWS, value)?` 返回入队和丢弃数 | 每个有空位的订阅者各收到一条 `Message<T>` |
| 等一个结果 | `request(&DOUBLE, 21).await?` 等待回复 | 一个订阅者收到 `Request<Q, R>`，可以回复、拒绝或转交回复权 |

**两种地址共用同一个回调入口。** 在部署的 `start` 中调用 `consumer(&address)?.register(...)?`。编译器从地址推导回调参数。

```rust
use vertx_rs::{Result, eventbus::{EventBus, MessageAddress, RequestAddress}};

const NEWS: MessageAddress<String> = MessageAddress::new("news");
const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");

fn register(event_bus: &EventBus) -> Result<()> {
    event_bus.consumer(&NEWS)?.register(|message| {
        println!("{}", message.body());
        Ok(())
    })?;

    event_bus.consumer(&DOUBLE)?.register(|request| {
        let doubled = request.body() * 2;
        request.reply(doubled)
    })?;
    Ok(())
}
```

`MessageAddress<T>` 只传单向消息，`RequestAddress<Q, R>` 还指定回复类型。两者都实现 `Address`，普通使用无需导入该 trait。

收发双方已经互相持有通道时，可直接用 Tokio 的 `mpsc` 传工作、`oneshot` 等一次结果、`watch` 观察最新状态。需要按地址路由、随部署注销、统一诊断或请求超时时用 EventBus。

## 再选谁来读取消息

| 使用场景 | 写法 | 丢弃返回值的效果 |
|---|---|---|
| 框架驱动回调 | `consumer(&address)?.register(callback)?` | 丢弃 `Subscription` 后继续消费。提前结束用 `unsubscribe().await` |
| 应用控制收件顺序 | `register_receiver(&address)?`，随后 `recv().await?` | 丢弃 `Receiver` 时立即注销，丢弃未读消息 |

同一地址可以有多个独立订阅。回调可以像[计数器](../examples/counter.rs)一样保存状态。手动收件可以像[两份广播](../examples/timers.rs)一样同时持有多个邮箱，或用 `register_receiver_with_capacity(&address, n)?` [限制排队数量](../examples/admission_limits.rs)。

## 配置回调消费者

`consumer` 只创建 Builder。在同一个 Context 上调用 `register` 时，框架校验最终配置并注册订阅。丢弃未激活的 Builder 或注册失败都不会留下订阅。

异步回调默认不限并发。一个请求等待回复时，同一个订阅可以继续处理下一条消息。需要严格逐条完成时，设置 `.max_concurrency(1)`。[延迟回复](../examples/deferred_reply.rs)显式限制为最多 4 个在途请求。

```rust
event_bus.consumer(&TRANSFORM)?
    .queue_capacity(8)
    .max_concurrency(4)
    .register(handle_transform)?;
```

用 `.options(options)` 一次替换全部设置，后续的单项设置只覆盖对应字段。

容量范围为 `1..=Semaphore::MAX_PERMITS`，默认 256 条。发送、广播和回复用 `DeliveryOptions` 设置 headers。请求用 `RequestOptions`，默认 30 秒，超时覆盖入队和等待回复。

`with_header` 追加单条，`with_headers` 替换整组。Headers 按插入顺序保存，键大小写敏感且可重复。`get` 返回第一个值的 `&str`，`get_all` 遍历所有匹配的值。迭代器同时借用 `Headers` 和查询键。取出的 `&str` 只借用 `Headers`，查询键释放后仍可使用。

## 固定消息地址

```rust
use vertx_rs::eventbus::MessageAddress;

const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
```

用 `event_bus.send(&HEARTBEAT, tick).await?` 向一个订阅者发送，用 `event_bus.publish(&HEARTBEAT, tick)?` 广播。订阅者通过 `event_bus.consumer(&HEARTBEAT)?.register(...)?` 注册，处理器收到 `Message<u32>`，可用 `into_parts()` 取出消息体和 headers。

`send` 的 Future 在首次轮询时选定订阅者。邮箱满时，发送任务让出执行权，等待这个邮箱腾出空位。成功返回的 `Ok(())` 表示消息已入队。没有订阅者时返回 `NoConsumer`，地址协议不匹配时返回 `TypeMismatch`，选中的订阅在入队前失效时返回 `ChannelClosed`，实例关闭时返回 `VertxClosed`。

如果 `send` 或 `sender.send_with_options` 选中的是正在调用它的订阅，能立即拿到空位就入队，拿不到就返回 `WouldDeadlock`。该订阅要等当前处理结束才能取下一条。即使同一地址还有其他订阅，本次发送也只针对已选中的邮箱。

调用方可用 `tokio::time::timeout(duration, event_bus.send(&HEARTBEAT, tick))` 限制等待时间。丢弃仍在等待的 Future 会释放排队位置。已入队的消息由订阅接管。

`try_send` 同步尝试一次，无空位时立即返回 `TrySendError::Full(body)`。其余错误为 `NoConsumer`、`TypeMismatch` 和 `Closed`，均可用 `into_inner()` 取回原值。本次不会改投下一个订阅。见[满邮箱拒绝新文件](../examples/admission_limits.rs)。

广播取得队列许可后才克隆消息体。`enqueued` 统计入队数，`dropped` 统计满队列或入队前注销的目标。无订阅者时两个计数都是零。关闭诊断时仍可读取报告。 [类型化心跳](examples.md#定时广播) · [满队列示例](examples.md#邮箱满了怎么办)

## 重复发送

```rust
use vertx_rs::{eventbus::EventBus, eventbus::MessageAddress, Result};

async fn submit(event_bus: &EventBus, configured: &str) -> Result<()> {
    let sender = event_bus
        .sender(&MessageAddress::<u32>::new(configured))
        .with_header("source", "sensor");
    for n in 0..100 {
        sender.send(n).await?;
    }
    Ok(())
}
```

单次发送可直接用 `event_bus.send`。循环发送时可以保存 `Sender<T>`，用 `sender.address()` 读取地址。创建时可以没有订阅者，发送时才检查订阅者和类型。克隆句柄保留各自的配置，消息体无需实现 `Clone`。

| 操作 | 发送时使用的消息头 |
|---|---|
| `sender.with_header` | 追加一个默认值，保留同名键的已有值 |
| `sender.with_headers` / `sender.with_options` | 分别替换全部默认消息头或全部默认投递配置 |
| `sender.send` / `sender.try_send` | 当前默认值 |
| `sender.send_with_options` | 只用本次配置，传 `DeliveryOptions::new()` 即可清空本次消息头。后续发送仍用原默认值 |

- 等待空位时，即使同名地址重新注册了订阅，当前发送也不会改投新订阅。下一次调用才会重新选取目标。
- 普通发送缓存当前线程最近一次的单订阅路由，按实例、地址内容和协议校验。预绑定发送者还会记住创建时的单个目标。两处只存弱引用，注销后可以释放队列并重绑。新订阅加入时撤销独占标记，多订阅共用一个轮询游标。
- 反复调用 `try_send` 不会主动让出执行权，循环发送宜用 `send().await`。
- 空 headers 的普通消息只存正文和一个空指针。只有携带 headers 时才分配消息头容器。应用可以用 [`correlation-id`](../examples/deferred_reply.rs) 关联请求与回复。

## 固定请求地址

```rust
use vertx_rs::eventbus::RequestAddress;

const LOOKUP: RequestAddress<u64, String> = RequestAddress::new("lookup");
```

请求在首次轮询时选路并开始计时，默认超时为 30 秒。每次调用独立选路，超时覆盖排队和等待回复。

| 需求 | 调用方式 | 返回值 |
|---|---|---|
| 只取正文 | `event_bus.request(&LOOKUP, id).await?` | `String` |
| 本次指定超时或请求头 | `event_bus.request_with_options(&LOOKUP, id, options).await?` | `String` |
| 同时取正文和回复头 | `event_bus.requester(&LOOKUP).request_full(id).await?` | `Response<String>`，可用 `into_parts()` 拆开 |

`request_with_options` 直接移交本次请求头。反复请求同一地址时，可在循环外创建 `let lookup = event_bus.requester(&LOOKUP).with_timeout(limit);`，随后调用 `lookup.request(id).await` 或 `lookup.request_full(id).await`。见[计数器示例](../examples/counter.rs)。

`Requester` 每次请求会复制默认配置。`with_header` 追加，`with_headers` 替换全部请求头，`with_options` 替换全部配置。克隆句柄无需请求或响应实现 `Clone`。

服务端用 `event_bus.consumer(&LOOKUP)?.register(...)?` 注册，处理器收到 `Request<u64, String>`。用 `reply` 回复正文，`reply_with_options` 附带 headers，`fail` 返回业务拒绝。
只转交回复权用 `request.into_reply_sender()`，同时取消息体用 `into_body_and_reply()`，还需要 headers 用 `into_parts()`。一次性 `ReplySender` 支持 `send`、`send_with_options` 和 `fail`。

用 `reply_sender.wait_closed().await` [观察调用方停止等待](../examples/request_timeout.rs)，也可以配合 `tokio::select!` [提前结束等待](../examples/deferred_reply.rs)。`is_closed()` 只反映检查时的状态，发送时仍需处理取消。请求取消或超时后，已入队的请求仍可被消费，迟到的回复返回 `ReplyClosed`。

回调返回的 `Result<()>` 表示处理是否成功。**回复内容由 `request.reply(value)` 决定。** 只返回 `Ok(())` 并丢弃请求，等待方会收到 `ReplyClosed`。如果要交给另一个任务回复，先把 `ReplySender` 转交给它。

| 接收方操作 | 请求方得到的结果 |
|---|---|
| `request.reply(value)` | `Ok(value)` |
| `request.reply(Err(Overflow))`，回复类型是业务 `Result` | `Ok(Err(Overflow))`，见[类型化服务](../examples/typed_service.rs) |
| `request.fail(400, "invalid")` | `Err(VertxError::RequestRejected { .. })`，见[主动拒绝与处理器异常](../examples/error_handling.rs) |
| 丢弃请求且没有保留回复句柄 | `Err(VertxError::ReplyClosed)` |

串行处理器请求选中自身时，等待容量前返回 `WouldDeadlock`，请求不会入队。同一 Context 的其他订阅可以继续工作。并发处理器有空闲名额时可以嵌套请求，同一订阅的所有名额相互等待或跨地址循环仍可能超时。避免循环依赖。

## 字节协议

进程内的单播和请求直接移动类型化的 Rust 值。业务在投递前或收到回复后用 `From`、`TryFrom` 转换。如果转换也有时间预算，在外层用 `timeout_at` 包住整个操作。

可选的 [vertx-rs-codec](../adapters/codec/README.md) 通过 `ByteRequestAdapter::new(&event_bus, address)` 选择默认 codec，支持 `Vec<u8>`、UTF-8 字符串和四字节大端 `u32`。自定义协议实现 `Codec<T>`，用 `ByteRequestAdapter::with_codecs` 传入请求及回复 codec。解码失败在投递前返回。TCP 分帧由连接层负责。[报价示例](../adapters/codec/examples/eventbus_codec.rs) · [分帧示例](../adapters/codec/examples/tcp_framed_request.rs)

## 运行时地址名与类型检查

地址名可以来自配置。用同一个构造方法借用 `&str`，并声明消息协议。消费者配置持有自己的地址名。

```rust
use vertx_rs::{eventbus::EventBus, eventbus::RequestAddress, Result};

async fn lookup(event_bus: &EventBus, configured_name: &str, id: u64) -> Result<String> {
    let address = RequestAddress::<u64, String>::new(configured_name);
    event_bus.request(&address, id).await
}
```

| 检查时机 | 约束 |
|---|---|
| 编译期 | 地址约束消息体、回复体和投递方法。只有 `Request` 及其一次性句柄提供回复方法 |
| 运行时 | 同一实例的首个存活订阅确定该地址名的协议。独立声明的同名地址发生协议或类型冲突时，注册或投递返回 `TypeMismatch`。最后一个订阅注销后允许重绑 |

## 手动接收

```rust
let mut inbox = event_bus.register_receiver(&HEARTBEAT)?;
let reader = ctx.spawn(async move {
    while let Some(message) = inbox.recv().await? {
        println!("{}", message.into_body());
    }
    Ok::<(), vertx_rs::VertxError>(())
})?;
```

- 在 `start` 注册，随后可移动到同一逻辑 Context 的任务。每次轮询都检查归属，裸 Tokio 任务或其他 Context 得到 `ContextMismatch`，队列保持原样。线程相同也不能替代 Context。
- `into_stream()` 支持流组合器，沿用原 Context 校验和退订规则，见[流传输](streams.md)。
- `recv().await` 返回 `Result<Option<M>>`，可放进 `select!`，取消挂起的等待不消费消息。接收端关闭后返回 `None`。处理错误和 panic 由调用方任务处理。
- `close()`、丢弃 Receiver 或停止作用域会摘路由、唤醒等待者、丢弃缓冲消息。外部仍持有 Receiver 也会清理。部署停止会等待已提交的发送释放队列。已取走的消息由调用方负责。
- 框架用最近一次轮询接收的任务判断自等待。转交到另一任务后，由新任务首次轮询更新记录。尚未轮询时无法识别自等待。需要共享一份可变状态时，可以让一个任务在循环内收消息，也可以像[计数器](../examples/counter.rs)一样让处理器闭包保存状态。

## 消费循环

框架在订阅所属的 Context 上调用回调。同一个 `register` 支持同步和异步两种写法，只有需要等待时才写 `async move`。

| 回调返回值 | 处理完成的时机 |
|---|---|
| `Result<()>` | 回调返回时完成 |
| `Future<Output = Result<()>>` | Future 完成时。等待期间默认可以继续启动新消息 |

三个入口都用 `consumer(&address)?.register(callback)?`，成功后返回 `Subscription`。

| 获取句柄的入口 | 句柄 → Builder | 回调及其 Future |
|---|---|---|
| `EventLoopContext::event_bus()` | `EventLoopBus` → `EventLoopConsumerBuilder` | 允许 `!Send`，见[共享本地状态](../examples/local_state.rs) |
| `WorkerContext::event_bus()` | `EventBus` → `ConsumerBuilder` | 要求 `Send`，见[两个 Worker](../examples/pipeline.rs) |
| `Vertx::event_bus()` | `EventBus` → `ConsumerBuilder` | 要求 `Send`，即使当前在 EventLoop 上 |

编译器根据句柄类型检查回调。两种句柄都要求回调和 Future 满足 `'static`，消息和回复类型满足 `Send + 'static`。

- 需要捕获 `Rc` 时，用普通 Verticle 的 `ctx.event_bus()`。在受管 EventLoop 回调中也可以用 `EventLoopContext::try_current()?.event_bus()`。把句柄传给辅助函数时，参数写成 `&EventLoopBus` 可保留这个能力，写成 `&EventBus` 则要求 `Send`。
- `EventLoopBus` 可克隆、跨线程发送。它的 `consumer` 绑定调用时所在的同实例 EventLoop Context，在 Worker 上调用会返回 `ContextMismatch`。发送、请求和手动收件通过 `Deref` 沿用 `EventBus` 的规则。

回复和处理完成是两个事件。调用方取消或超时后再回复，回复方拿到 `Err(VertxError::ReplyClosed)`，诊断计入 `late_replies`。受管回调返回 `ReplyClosed` 时，订阅继续消费，不触发异常回调。这条规则看回调最终返回的错误，嵌套请求通过 `?` 传出的 `ReplyClosed` 也一样。需要区分下游未回复时，在回调里捕获该错误并用 `request.fail(...)` 告知上游。手动收件由应用自行处理错误。

处理器返回其他非取消错误或发生可展开的 panic 时，框架在接收方 Context 中同步报告异常，随后继续消费。等待子任务得到的 `TaskCancelled` 仍按单条消息失败上报。回调、Future 的轮询和析构都沿用[接收任务的日志上下文](diagnostics.md#eventbus-日志归属)。[异常路由](diagnostics.md#异常路由) · [延迟回复示例](examples.md#延迟回复)

### 邮箱与在途处理

每个订阅的邮箱容量包含已入队的消息和投递时临时占用的槽位。等待空位的发送者不占槽。`max_concurrency(n)` 单独限制每个订阅的在途处理数量。默认不限制在途数量，下游变慢时，即使邮箱为空，等待中的 Future 也可能持续占用更多内存。见[积压日志](diagnostics.md#eventbus-积压日志)。消息按出队顺序启动，完成和回复顺序可以不同。达到显式配置的在途上限时继续保留邮箱消息，邮箱满后向发送方施加背压。

同步处理器在取出消息后直接调用。串行异步处理器先轮询本条 Future，若返回 `Pending`，再同时等待同一个 Future 和注销信号。注销时先释放缓冲请求，再等正在运行的回调。并发异步处理器用 `FuturesUnordered` 管理在途 Future。三种路径都隔离单条业务异常，并在回调、轮询和析构期间恢复接收任务的日志上下文。

Worker 的每个受管订阅累计取出 64 条消息后，在领取下一条之前主动让出执行权。同步、串行异步和并发异步处理都按取出的消息计数，处理失败也计入。等待中、取消或未被 `select!` 选中的接收不扣次数。让出时保持在途 Future 和邮箱顺序。

[消费循环](../src/eventbus/consumer.rs)先检查订阅还能否启动回调，再通过[消费预算](../src/eventbus/budget.rs)决定本次是否读取[邮箱](../src/eventbus/receiver.rs)。Worker 每个订阅独立计数。EventLoop 直接读取，沿用 Tokio 的协作调度。手动 `Receiver` 的消费循环由业务控制。

需要同步计算时用 `ctx.spawn_blocking(f)?.await?`。要求同一来源依次执行时，选择[启用保序的阻塞池](../examples/ordered_blocking.rs)。

## 归属与竞态

注册需要同一 Vertx 实例的受管 Context。跨实例、裸 Tokio 任务或同步 blocking 中的注册会返回 `ContextMismatch`。两种 Builder 都绑定创建时的 Context，必须回到同一 Context 激活。即便在同一条 OS 线程，换一个 Context 也会得到 `ContextMismatch`。手动接收的 `recv` 同样检查归属。

要让订阅跟随实例，在 `vertx.spawn(...)` 或 `vertx.new_context()?.spawn(...)` 的任务内通过 `event_bus` 注册。

在 Verticle 的 `start` 中注册消费者，应用侧用 `deploy(...).await?` 确认注册完成，再发送第一条消息。调用某个业务可复用同一地址，由 `send` 或 `request` 轮询选择一个消费者。需要命中指定实例时，为它配置独立地址，例如 `inventory.warehouse-42`，调用方按同一名称构造类型化地址。该实例完成停止且地址无其他消费者时，新请求得到 `NoConsumer`。 [停止服务后再请求](../examples/deployment_management.rs)

- 丢弃 `Subscription` 后，订阅继续由所属作用域管理。`begin_unsubscribe()` 立即摘路由。`unsubscribe().await` 首次轮询才发起注销，清掉排队消息，并等待在途回调和析构。
- `wait_closed()` 可反复观察结果。回调可调用 `begin_unsubscribe()` 自行注销。在自身任务里等待会返回 `WouldDeadlock`。
- 作用域停止时，协作退出返回 `DeploymentUnavailable` 或 `VertxClosed`。排空超时后的强制中止返回 `TaskCancelled`。已经开始的注销若正常收尾，仍返回 `Ok(())`。
- 框架在同一次作用域准入中登记地址、订阅 ID 和路由。作用域开始停止后拒绝新订阅。
- 注销时先在路由锁内标记失活、移除目标并更新计数，随后在锁外取消并释放 sender。最后一个订阅注销时一并移除该地址的轮询状态。

## 限制队列外的工作

[文件与控制指令示例](../examples/admission_limits.rs)用两个独立邮箱。文件邮箱只能排一份，消费者一次处理一份。取走文件 1 后，文件 2 就能入队。文件 3 被拒绝时，控制指令仍能送达。

| 想限制什么 | 怎么做 |
|---|---|
| 等待处理的消息数 | 给邮箱设置容量。满时用 `send().await` 等空位，或用 `try_send` 取回未入队的值 |
| 正在处理的消息数 | 回调用 `max_concurrency(n)`。手动收件时先处理完这一条，再 `recv` 下一条 |
| 已提交的 blocking 工作 | 每个消费者提交后等待工作完成，再接下一份。已开始的工作会运行到返回，丢弃句柄不能抢占它 |
| 等待回复的请求数 | 用固定数量的调用任务从有界通道取工作，每个任务等到回复或超时再取下一份 |

邮箱容量只计算排队的消息和投递时占用的槽位。每来一条消息就 `spawn` 一个任务去等空位，仍可能堆积大量任务。让生产者直接等待发送，能把压力传回上游。

排队和请求共用一个时间预算时，先算出截止时间 `deadline`。从上游通道取出工作后，检查剩余时间，再把 `deadline.saturating_duration_since(tokio::time::Instant::now())` 传给 `RequestOptions::new().with_timeout(...)`。预算耗尽就跳过这次请求。超时后服务端仍可能执行，重试写操作要考虑幂等。

## API 取舍

手动收件只有一个读取者，容量可以在创建邮箱时直接指定。`max_concurrency` 控制框架驱动的回调数量，只在回调消费者的 Builder 上配置。

[计数器](../examples/counter.rs)只需要回复正文，[延迟回复](../examples/deferred_reply.rs)还需要回复头。集成测试还直接轮询请求 Future，[字节适配器](../adapters/codec/src/lib.rs) 需要按次传入 `RequestOptions`。

| 候选方案 | 评估结论 |
|---|---|
| `request(...).with_timeout(...).full().await` | 保留普通 Rust Future。链式配置已有 `requester(&addr).with_timeout(...)`，适合复用。只实现 `IntoFuture` 的配置对象会改变直接轮询的用法 |
| 请求一律返回 `Response<R>` | 保留默认返回正文。多数调用只读正文，需要回复头时用 `Requester::request_full`，见[延迟回复](../examples/deferred_reply.rs) |
| 增加 `Publisher` | 继续用 `publish` 和 `publish_with_options`。[定时广播](../examples/timers.rs) 已能直接复用同一地址，每轮仍需查询全部当前订阅者 |

在 Rust 1.100.1 和 Tokio 1.54.0 下做了最小编译验证。只实现 `IntoFuture` 的对象可直接用于 `.await`、`tokio::select!` 和 `tokio::try_join!`。但用 `pin!` 固定后直接调用 `poll` 会报 E0599，需要先调用 `into_future()`。[请求测试](../tests/integration/typed_request.rs) 用直接轮询区分等待入队和等待回复，现有调用需要继续可用。

若单次链式配置有明确需求，候选类型应实现 `Future`，保留借用地址的生命周期、首次轮询才发请求、取消后释放等待和已入队请求不撤回的行为。还要验证无需为每次请求额外分配堆内存。若多个广播点需要复用同一组配置，再评估独立的 `Publisher`。

## 相关主题

[Stream、Sink 与背压传输](streams.md) · [生命周期与关闭](lifecycle.md) · [异常路由](diagnostics.md#异常路由)
