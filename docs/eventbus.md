# EventBus

[返回文档索引](index.md)

用 `vertx.event_bus()` 获取实例的共享总线，在部署的 `start` 中可以用 `ctx.vertx().event_bus()`。发送可以跨线程，注册时绑定当前实例的受管 Context。所有通信类型都从 `vertx_rs::eventbus` 导入。

## 先选通信方式

| 需求 | 发起方 | 接收方 |
|---|---|---|
| 交给一个订阅者 | `send(&NEWS, value).await?` 等待入队 | `on_message` 处理 `Message<T>` |
| 广播给所有订阅者 | `publish(&NEWS, value)?` 返回入队和丢弃数 | 邮箱有空位的订阅者各收到一条，满邮箱跳过 |
| 等一个结果 | `request(&DOUBLE, 21).await?` 等待回复 | `respond` 接收正文，返回的 Future 产出回复正文 |
| 自己决定何时回复或拒绝 | 同样用 `request` | `on_request` 接收 `Request<Q, R>`，调用 `reply`、`fail` 或转交回复权 |

发送和接收双方共用地址声明。`MessageAddress<T>` 只能传单向消息，`RequestAddress<Q, R>` 还指定了回复类型。两者都实现 `Address`，编译器根据地址推导 `consumer` 和 `receiver` 的接收类型。普通使用无需导入该 trait。

```text
MessageAddress<T>     → receiver(&NEWS)   → recv().await → Message<T>
RequestAddress<Q, R>  → receiver(&DOUBLE) → recv().await → Request<Q, R>
```

收发双方已经互相持有通道时，可直接用 Tokio 的 `mpsc` 传工作、`oneshot` 等一次结果、`watch` 观察最新状态。需要按地址路由、随部署注销、统一诊断或请求超时时用 EventBus。

## 再选谁来读取消息

| 入口 | 得到的对象 | 何时注册 | 丢弃对象的效果 |
|---|---|---|---|
| `on_message`、`on_request`、`respond` | `Subscription` | 立即注册，框架驱动回调 | 订阅继续运行。提前结束用 `unsubscribe().await` |
| `consumer` | `ConsumerBuilder` | 调用 `register` 或请求专用的 `respond` 时注册 | 未激活的 Builder 没有订阅 |
| `receiver`、`receiver_with_capacity` | `Receiver` | 立即注册，应用自行 `recv().await` | 立即注销，丢弃未读消息 |

同一地址可以有多个独立订阅。`receiver` 适合在一个任务里按顺序读写状态，见[计数器](../examples/counter.rs)和[两份广播](../examples/timers.rs)。

## 配置回调消费者

需要配置容量或并发时用 Builder。创建和激活必须在同一个 Context 上。激活时校验最终配置，失败不会留下订阅。用 `.options(options)` 一次替换全部设置，后续的单项设置只覆盖对应字段。

```rust
let event_bus = vertx.event_bus();
event_bus.consumer(&HEARTBEAT)?
    .queue_capacity(8)
    .register(|message| {
        println!("{}", message.body());
        Ok(())
    })?;
event_bus.consumer(&LOOKUP)?
    .max_concurrency(4)
    .respond(|id| async move { id.to_string() })?;
```

容量范围为 `1..=Semaphore::MAX_PERMITS`，默认 256 条。发送、广播和回复用 `DeliveryOptions` 设置 headers。请求用 `RequestOptions`，默认 30 秒，超时覆盖入队和等待回复。

`with_header` 追加单条，`with_headers` 替换整组。Headers 按插入顺序保存，键大小写敏感且可重复。`get` 返回第一个值的 `&str`，`get_all` 遍历所有匹配的值。迭代器同时借用 `Headers` 和查询键。取出的 `&str` 只借用 `Headers`，查询键释放后仍可使用。

## 固定消息地址

```rust
use vertx_rs::eventbus::MessageAddress;

const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
```

用 `event_bus.send(&HEARTBEAT, tick).await?` 向一个订阅者发送，用 `event_bus.publish(&HEARTBEAT, tick)?` 广播。订阅者通过 `event_bus.on_message(&HEARTBEAT, ...)` 注册，处理器收到 `Message<u32>`，可用 `into_parts()` 取出消息体和 headers。

`send` 的 Future 在首次轮询时选定订阅者。邮箱满时，发送任务让出执行权，等待这个邮箱腾出空位。成功返回的 `Ok(())` 表示消息已入队。没有订阅者时返回 `NoConsumer`，地址协议不匹配时返回 `TypeMismatch`，选中的订阅在入队前失效时返回 `ChannelClosed`，实例关闭时返回 `VertxClosed`。

如果 `send` 或 `send_with_options` 选中的是正在调用它的订阅，能立即拿到空位就入队，拿不到就返回 `WouldDeadlock`。该订阅要等当前处理结束才能取下一条。即使同一地址还有其他订阅，本次发送也只针对已选中的邮箱。

调用方可用 `tokio::time::timeout(duration, event_bus.send(&HEARTBEAT, tick))` 限制等待时间。丢弃仍在等待的 Future 会释放排队位置。已入队的消息由订阅接管。

`try_send` 同步尝试一次，无空位时立即返回 `TrySendError::Full(body)`。其余错误为 `NoConsumer`、`TypeMismatch` 和 `Closed`，均可用 `into_inner()` 取回原值。本次不会改投下一个订阅。

广播取得队列许可后才克隆消息体。`enqueued` 统计入队数，`dropped` 统计满队列或入队前注销的目标。无订阅者时两个计数都是零。关闭诊断时仍可读取报告。 [类型化心跳](examples.md#timers定时广播) · [满队列示例](examples.md#bounded_mailbox确定性观察满队列)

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

单次发送可直接用 `event_bus.send`。循环发送时可以保存 `Sender<T>`，用 `sender.address()` 读取地址。创建时可以没有订阅者，发送或预留容量时才检查订阅者和类型。克隆句柄保留各自的配置，消息体无需实现 `Clone`。

| 操作 | 发送时使用的消息头 |
|---|---|
| `sender.with_header` | 追加一个默认值，保留同名键的已有值 |
| `sender.with_headers` / `sender.with_options` | 分别替换全部默认消息头或全部默认投递配置 |
| `sender.send` / `sender.try_send` | 当前默认值 |
| `permit.send` | 调用 `sender.reserve().await?` 时保存的默认值 |
| `sender.send_with_options` / `permit.send_with_options` | 只用本次配置，传 `DeliveryOptions::new()` 即可清空本次消息头。后续发送仍用原默认值 |

- 构造消息成本较高时，先 `let permit = sender.reserve().await?;`，再 `permit.send(body)?;` 或 `permit.send_with_options(body, options)?;`。每张 `SendPermit` 占一个队列空位，发送时记录追踪信息。取消等待或丢弃许可会释放资源。订阅停止后发送返回 `ChannelClosed`，实例关闭后返回 `VertxClosed`，不会转发给同名新订阅。见[容量示例](../examples/bounded_mailbox.rs)。
- 普通发送缓存当前线程最近一次的单订阅路由，按实例、地址内容和协议校验。预绑定发送者还会记住创建时的单个目标。两处只存弱引用，注销后可以释放队列并重绑。新订阅加入时撤销独占标记，多订阅共用一个轮询游标。
- 发送 Future 首次轮询时选定目标。先尝试借用空位，满时进入 Tokio 的有界等待队列。等待期间目标失效会返回错误。发送成功只确认入队。反复调用 `try_send` 不会主动让出执行权，热循环宜用 `send().await`。
- 空 headers 且未采样、发送方没有日志订阅器时，队列只存正文和一个空的元数据指针。携带 headers、命中采样或传播日志上下文时按需分配元数据。计时和导出见[事件总线观测](diagnostics.md#事件总线观测)。

## 固定请求地址

```rust
use vertx_rs::eventbus::RequestAddress;

const LOOKUP: RequestAddress<u64, String> = RequestAddress::new("lookup");
```

多次请求同一地址时，用 `let lookup = event_bus.requester(&LOOKUP).with_timeout(limit);`，随后调用 `lookup.request(id).await` 或 `lookup.request_full(id).await`。每次独立选路、计时，默认 30 秒。`with_header` 追加，`with_headers` 替换全部请求头，`with_options` 替换全部配置。克隆句柄无需请求或响应实现 `Clone`。见[计数器示例](../examples/counter.rs)。

单次调用按是否需要自定义配置和回复头选择方法。调用方法只创建 Future，首次被轮询时才选路并开始计时。

| 期望结果 | 默认配置 | 传入 `RequestOptions` |
|---|---|---|
| 正文 `R` | `request` | `request_with_options` |
| 正文和回复头 `Response<R>` | `request_full` | `request_full_with_options` |

例如 `event_bus.request(&LOOKUP, id).await?` 得到 `String`。需要回复头时用 `event_bus.request_full(&LOOKUP, id).await?`，再调用 `into_parts()` 取出正文和回复头。

服务端用 `event_bus.on_request(&LOOKUP, ...)` 注册并启动任务，处理器收到 `Request<u64, String>`。用 `reply` 回复正文，`reply_with_options` 附带 headers，`fail` 返回业务拒绝。
只转交回复权用 `request.into_reply_sender()`，同时取消息体用 `into_body_and_reply()`，还需要 headers 用 `into_parts()`。一次性 `ReplySender` 支持 `send`、`send_with_options` 和 `fail`。

用 `reply_sender.closed().await` [观察请求取消](../examples/request_cancellation.rs)，也可以配合 `tokio::select!` [提前结束等待](../examples/deferred_reply.rs)。`is_closed()` 只反映检查时的状态，发送时仍需处理取消。请求取消或超时后，已入队的请求仍可被消费，迟到的回复返回 `ReplyClosed`。

简单服务用 `event_bus.respond(&LOOKUP, |id| async move { id.to_string() })?`。若回复类型是业务的 `Result<T, E>`，请求返回外层框架结果和内层业务结果。回调发生 panic 仍走单条异常隔离。自动回复遇到请求方离开时记入诊断，继续处理下一条。[类型化服务](../examples/typed_service.rs)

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
let mut inbox = event_bus.receiver(&HEARTBEAT)?;
let reader = ctx.spawn(async move {
    while let Some((message, trace)) = inbox.recv_traced().await? {
        trace.instrument(async move { println!("{}", message.into_body()) }).await;
    }
    Ok::<(), vertx_rs::VertxError>(())
})?;
```

- 在 `start` 注册，随后可移动到同一逻辑 Context 的任务。每次轮询都检查归属，裸 Tokio 任务或其他 Context 得到 `ContextMismatch`，队列保持原样。线程相同也不能替代 Context。
- `into_stream()` 支持流组合器，沿用原 Context 校验和退订规则，见[流传输](streams.md)。
- `recv().await` 返回 `Result<Option<M>>`，可放进 `select!`，取消挂起的等待不消费消息。接收端关闭后返回 `None`。处理错误和 panic 由调用方任务处理。需要传播消息追踪时用 `recv_traced` 配合 `instrument`。
- `close()`、丢弃 Receiver 或停止作用域会摘路由、唤醒等待者、丢弃缓冲消息。外部仍持有 Receiver 也会清理。部署停止会等待已提交的发送释放队列。已取走的消息由调用方负责。
- 框架用最近一次轮询接收的任务判断自等待。转交到另一任务后，由新任务首次轮询更新记录。尚未轮询时无法识别自等待。需要共享一份可变状态时，让一个任务在循环内收消息。[计数器](../examples/counter.rs)

## 消费循环

在 `start` 里用 `on_message` 或 `on_request` 直接注册回调。框架在订阅所属的 Context 上调用回调并轮询它返回的 Future。同一个地址可以同时注册同步和异步回调。

| 回调返回值 | 处理完成的时机 |
|---|---|
| `Result<()>` | 回调返回时完成 |
| `Future<Output = Result<()>>` | Future 完成时。等待期间其他消息可按在途上限启动 |

| 回调及其 Future | 直接注册 | Builder 激活 |
|---|---|---|
| 实现 `Send`，可在 EventLoop 或 Worker 注册 | `on_message`、`on_request`、`respond` | `register`、`respond` |
| 允许 `!Send`，仅在 EventLoop 注册 | — | `register_local`、`respond_local` |

注册成功后返回 `Subscription`。普通回调在注册时所在的 Context 执行。在 EventLoop 上跨 await 持有 `Rc` 时用 `_local`，见[本地状态](../examples/local_state.rs)。Worker 调用 `_local` 返回 `ContextMismatch`。

```rust
use vertx_rs::{eventbus::RequestAddress, Result, Verticle, EventLoopContext};

const DOUBLE: RequestAddress<u32, u32> = RequestAddress::new("double");

struct Service;
impl Verticle for Service {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        ctx.vertx().event_bus().on_request(&DOUBLE, |request| {
            match request.body().checked_mul(2) {
                Some(value) => request.reply(value),
                None => request.fail(400, "value is too large"),
            }
        })?;
        Ok(())
    }
}
```

手动回复和处理完成是两个事件。请求方等待回复。处理器返回错误或发生可展开的 panic 时，框架在接收方 Context 中同步报告异常，随后继续消费。处理器等待子任务时返回的 `TaskCancelled` 也按单条消息失败上报，订阅继续消费。发生异常时，若回复句柄随消息释放，请求方收到 `ReplyClosed`。每条消息的处理 span 覆盖回调、Future 的轮询和析构。 [异常路由](diagnostics.md#异常路由) · [延迟回复示例](examples.md#deferred_reply定时延迟回复)

### 邮箱与在途处理

邮箱容量限制等待或预留的消息数，`max_concurrency(n)` 单独限制每个订阅的在途处理数量。默认每个订阅逐条完成，设置大于 1 的上限可显式并发。消息按出队顺序启动，完成和回复顺序可以不同。达到在途上限时继续保留邮箱消息，邮箱满后向发送方施加背压。

同步处理器在取出消息后直接调用。串行异步处理器先轮询本条 Future，若返回 `Pending`，再同时等待同一个 Future 和注销信号。注销时先释放缓冲请求，再等正在运行的回调。只有显式并发的异步处理器才维护多个在途 Future。三种路径都隔离单条业务异常，并在回调、轮询和析构期间恢复发送方的日志上下文。

Worker 的每个受管订阅累计取出 64 条消息后，在领取下一条之前主动让出执行权。同步、串行异步和并发异步处理都按取出的消息计数，处理失败也计入。等待中、取消或未被 `select!` 选中的接收不扣次数。让出时保持在途 Future 和邮箱顺序。

[消费循环](../src/eventbus/consumer.rs)先检查订阅还能否启动回调，再通过[消费预算](../src/eventbus/budget.rs)决定本次是否读取[邮箱](../src/eventbus/receiver.rs)。Worker 每个订阅独立计数。EventLoop 直接读取，沿用 Tokio 的协作调度。手动 `Receiver` 的消费循环由业务控制。

需要同步计算时用 `ctx.spawn_blocking(f)?.await?`。要求同一来源依次执行时用 `spawn_ordered_blocking`。见[满队列示例](examples.md#bounded_mailbox确定性观察满队列)。

## 归属与竞态

注册需要同一 Vertx 实例的受管 Context。跨实例、裸 Tokio 任务或同步 blocking 中的注册会返回 `ContextMismatch`。`ConsumerBuilder` 绑定创建时的 Context，必须回到同一 Context 激活。即便在同一条 OS 线程，换一个 Context 也会得到 `ContextMismatch`。手动接收的 `recv` 同样检查归属。

要让订阅跟随实例，在 `vertx.spawn(...)` 或 `vertx.new_context()?.spawn(...)` 的任务内通过 `event_bus` 注册。

在 Verticle 的 `start` 中注册消费者，应用侧用 `deploy(...).await?` 确认注册完成，再发送第一条消息。调用某个业务可复用同一地址，由 `send` 或 `request` 轮询选择一个消费者。需要命中指定实例时，为它配置独立地址，例如 `inventory.warehouse-42`，调用方按同一名称构造类型化地址。该实例完成停止且地址无其他消费者时，新请求得到 `NoConsumer`。 [外部派发示例](examples.md#external_dispatch-外部派发)

- 丢弃 `Subscription` 后，订阅继续由所属作用域管理。`begin_unsubscribe()` 立即摘路由。`unsubscribe().await` 首次轮询才发起注销，清掉排队消息，并等待在途回调和析构。
- `wait_closed()` 可反复观察结果。回调可调用 `begin_unsubscribe()` 自行注销。在自身任务里等待会返回 `WouldDeadlock`。
- 作用域停止时，协作退出返回 `DeploymentUnavailable` 或 `VertxClosed`。排空超时后的强制中止返回 `TaskCancelled`。已经开始的注销若正常收尾，仍返回 `Ok(())`。
- 框架在同一次作用域准入中登记地址、订阅 ID 和路由。作用域开始停止后拒绝新订阅。
- 注销时先在路由锁内标记失活、移除目标并更新计数，随后在锁外取消并释放 sender。最后一个订阅注销时一并移除该地址的轮询状态。

## 限制队列外的工作

| 资源 | 限制位置 | 满载后怎么做 |
|---|---|---|
| 异步任务 | 在 `spawn` 前获取 Tokio 信号量许可，移入 Future | 上游有界时可等，否则用 `try_acquire_owned` 拒绝。每项工作先建等待任务会让任务数继续增长 |
| blocking | 提交前按业务分组取许可，移入闭包 | 等待时用 `run_until_stopping` 和截止时间。丢弃句柄不归还许可，排队取消可能要等出队。已开始的作业不能被抢占 |
| 消息 | 容量按每订阅条数计算，预留也占槽 | 可合并的通知遇到 Full 可以合并，其他错误按路由、类型或关闭处理。必须送达时先等待预留，再构造正文 |
| 请求 | 调用前限制未完成请求数，服务端单独限制并发 | 等许可和请求共用同一个截止时间。超时未必意味着服务端没有执行，重试写操作要考虑幂等 |

先算出 `deadline`，用 `tokio::time::timeout_at(deadline, permits.acquire_owned())` 限制准入等待。取得许可后先检查剩余时间，预算耗尽就直接退出。将 `deadline.saturating_duration_since(tokio::time::Instant::now())` 传给 `RequestOptions::new().with_timeout(...)`，持有许可直到请求结束。服务端可监听 `ReplySender::closed()`。

[分组限额示例](../examples/admission_limits.rs)用不同的信号量限制文件作业和控制作业。Worker 数只限制同时执行的线程数。两组共用线程池，信号量不能预留线程，也不会限制已排队消息的字节数。

## API 取舍

本次评估统计了 33 个核心示例里的调用点，包含 `EventBus` 和复用句柄。`request` 有 22 处，`request_full` 只有 1 处，`publish` 有 2 处。集成测试还直接轮询请求 Future，[字节适配器](../adapters/codec/src/lib.rs) 需要按次传入 `RequestOptions`。

| 候选方案 | 评估结论 |
|---|---|
| `request(...).with_timeout(...).full().await` | 保留普通 Rust Future。链式配置已有 `requester(&addr).with_timeout(...)`，适合复用。只实现 `IntoFuture` 的配置对象会改变直接轮询的用法 |
| 请求一律返回 `Response<R>` | 保留默认返回正文。多数调用只读正文，需要回复头时显式用 `request_full`，见[延迟回复](../examples/deferred_reply.rs) |
| 增加 `Publisher` | 继续用 `publish` 和 `publish_with_options`。[定时广播](../examples/timers.rs) 已能直接复用同一地址，每轮仍需查询全部当前订阅者 |

在 Rust 1.100.1 和 Tokio 1.54.0 下做了最小编译验证。只实现 `IntoFuture` 的对象可直接用于 `.await`、`tokio::select!` 和 `tokio::try_join!`。但用 `pin!` 固定后直接调用 `poll` 会报 E0599，需要先调用 `into_future()`。[请求测试](../tests/integration/typed_request.rs) 用直接轮询区分等待入队和等待回复，现有调用需要继续可用。

若单次链式配置有明确需求，候选类型应实现 `Future`，保留借用地址的生命周期、首次轮询才发请求、取消后释放等待和已入队请求不撤回的行为。还要验证无需为每次请求额外分配堆内存。若多个广播点需要复用同一组配置，再评估独立的 `Publisher`。

## 相关主题

[Stream、Sink 与背压传输](streams.md) · [生命周期与关闭](lifecycle.md) · [异常路由](diagnostics.md#异常路由)
