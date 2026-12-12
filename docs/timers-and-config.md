# Timer 与配置

[返回文档索引](index.md)

在当前任务里等一次用 `sleep().await`。定时后单独运行一次回调用 `set_timer`，重复运行回调用 `set_periodic`。需要自己取消一次等待或逐次读取 tick 时，使用 `timer` 或 `periodic`。

| 入口 | 用途 |
|---|---|
| `vertx.sleep(delay).await?` | 在调用方等待一次延迟 |
| `vertx.set_timer(delay, callback)?` | 注册一次性受管回调，返回 `TimerHandle` |
| `vertx.set_periodic(initial_delay, period, callback)?` | 注册串行的周期回调，返回 `TimerHandle` |
| `vertx.timer(delay)?` | 创建可单独取消的一次性 Future |
| `vertx.periodic(initial_delay, period)?` | 用 `tick().await?` 逐次等待，调用方决定等待几次 |

Timer 创建时记录绝对 deadline，首次 poll 再晚也不会重新计算延迟。
Periodic 创建时同样记录起点，首次 tick 才初始化 Tokio interval；错过 tick 使用 Skip 策略。
取消检查优先于同轮到期，is_cancelled 同时反映显式取消和作用域取消。
一次性 Timer 在 poll 得到结果时记录最终状态。正常完成后，后续关闭或取消不会改变状态。
从本实例的部署创建的 Timer 随部署停止取消，框架外及跨实例创建的 Timer 随目标实例关闭取消。
创建接口返回 `Result`。零周期或初始 deadline 无法表示时返回 `InvalidOptions`，关闭后返回相应生命周期错误。
`sleep` 在调用时确定期限和作用域，创建错误和取消结果都由 `.await` 返回。
等待 Timer/tick 需要 Tokio 时间驱动；Timer 对象不会把调用方 Future 派发到其他 Context。

回调注册后调用方可以继续执行。定时回调接收 `Vertx`，通过 `CallbackOutput` 支持直接返回 `Result<()>` 或返回产出这个结果的 Future。闭包与 Future 都要求 `Send + 'static`。调用时继承本实例当前的 Context，框架外调用则轮选一个实例级 EventLoop。需要捕获 `Rc` 时，可用 `spawn_local` 等待 Timer 或 tick。

丢弃 `TimerHandle` 后，定时器继续受所属作用域管理。调用 `cancel()` 跳过尚未开始的触发。已开始的回调可以完成，一次性回调保留自身结果，周期回调完成后跳过下一轮。等待句柄时，跳过触发返回 `TimerCancelled`。作用域在任务首次 poll 前停止或超出排空期限时，沿用受管任务的取消结果。回调报错则结束定时器，走异常上报，等待句柄可读到原错误。

[定时延迟回复示例](examples.md#deferred_reply定时延迟回复) · [定时广播示例](examples.md#timers定时广播)

| 配置 | 默认 |
|---|---|
| EventLoop 线程数 | 2 × available_parallelism()，builder 可覆盖 |
| Worker 与 blocking 共用的 OS 线程数 | 20，worker_threads 可覆盖 |
| 消费者邮箱容量 | 256 条，可用 `ConsumerOptions::with_capacity` 配置 |
| 消费者处理顺序 | 同步回调逐条完成，异步处理按订阅的在途上限重叠 |
| 请求 timeout | 30 秒 |

`execute_blocking(f)` 等价于 `execute_blocking_with(f, true)`，用每个来源 Context 的公平锁保持 FIFO。`execute_blocking_with(f, false)` 跳过该锁，实际并行度受共享 Worker 池限制。独立的外部调用各有自己的来源，可以并行占用 Worker。
如果有序闭包首次 poll 同一 Context 的另一个有序 blocking Future，框架会在排队前返回 `WouldDeadlock`。占用同池唯一 Worker 的 blocking 闭包首次 poll 任一 blocking 入口时，也会得到该错误。可以在闭包内构造 Future，等外层闭包结束后再 poll。
等待 FIFO 时只登记诊断记录，取得执行顺序后再次检查准入，再登记关闭需要等待的操作。
作用域关闭后，等待有序准入和尚未开始的普通操作跳过用户闭包，已开始的操作自然结束。
普通工作结束后，`stop` 使用独立的 FIFO 锁执行清理。调用方保留且不再轮询的普通等待 Future 不会挡住清理或线程回收。
阻塞任务提交后，等待方取消不撤回操作；跟踪记录保持到实际闭包结束。
池内线程被同步操作占满时，其他 Worker 工作等待；关闭超时检测在 EventLoop/调用方上继续工作。

## 关闭选项

用 `VertxRuntime::builder().shutdown_options(options)` 设置关闭选项。

| `ShutdownOptions` 字段 | 默认 | 控制范围 |
|---|---|---|
| `task_drain_grace` | 500 毫秒 | 作用域关闭时让受管任务协作退出的期限。零表示立即请求中止，清理仍等任务退出 |

用 `tokio::time::timeout` 设置单次调用的等待期限。超时后后台清理继续，用 `stopped()` 或 `closed()` 读取最终结果。TCP 的 `grace` 从发起时计时，控制连接排空截止点。排空到期后，框架请求中止剩余连接，再等清理完成。 [生命周期](lifecycle.md#关闭实例与服务)

## 工具链与依赖

项目要求 Rust 1.100.0 或更高版本，使用 Edition 2024 和 Cargo resolver 3。库版本为 0.3.0。
VertxRuntimeBuilder、DeliveryOptions、RequestOptions、ConsumerOptions 标记 must_use，避免丢弃配置结果。
直接依赖最低版本为 Tokio 1.54.0、tokio-util 0.7.20、thiserror 2.0.21、
futures 0.3.34、dashmap 6.2.1、tracing 0.1.44；示例/测试使用 tracing-subscriber 0.3.23 的 env-filter/json。
普通依赖启用 Tokio rt/sync/macros/time/net，开发依赖启用 full/test-util。生命周期使用原生 Future trait 签名。
测试使用 rstest 0.28.0，关闭默认特性；参数化和 fixture 只影响开发依赖，不向库引入额外计时器或执行器。
Cargo.lock 沿用库项目的忽略策略；这里记录最低版本，不承诺后续解析始终锁定到同一组补丁版本。

## 相关主题

[执行模型与 Context](execution-model.md)、[原生 Worker 调度与 Future 组合](worker-and-futures.md)。
