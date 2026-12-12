# Tokio Time 与配置

[返回文档索引](index.md)

时间直接用 `tokio::time`。由谁轮询 Future 决定代码恢复在哪个线程，时间驱动只负责到期唤醒。

| 任务位置 | 到期后在哪里继续执行 |
|---|---|
| 普通 Verticle、同一 Context 上的 `spawn` / `spawn_local` | 原 EventLoop 线程，可在本地任务里跨 await 保留 `Rc` |
| WorkerVerticle 及其受管任务 | 共享 Worker 池，保留逻辑 Context，物理线程可以改变 |
| 外层应用、裸 `tokio::spawn` | 由调用方或 Tokio 调度。不会自动加入部署或继承逻辑 Context |

## 选择等待方式

| 需求 | 写法 |
|---|---|
| 延迟一次、等到指定时刻 | `sleep(delay)`、`sleep_until(deadline)` |
| 限制相对时长、共享绝对截止时间 | `timeout(limit, operation)`、`timeout_at(deadline, operation)` |
| 立即执行首轮，随后按固定节拍 | `interval(period)` 的第一次 tick 立即就绪 |
| 首轮也延迟 | `interval_at(Instant::now() + delay, period)` |
| 每次完成后等固定时间 | 在循环末尾 `sleep(delay).await`，业务耗时计入两次启动间隔 |
| 业务重试 | 应用决定可重试错误、退避、次数、总截止时间与幂等性 |

周期必须大于零。错过多轮时，默认 `Burst` 逐次补齐，`Skip` 跳到原节拍的下一个未来时间，`Delay` 从实际观察到过期的时刻重新计时。心跳通常选 `Skip`。

## 在部署里启动周期工作

```rust
use std::time::Duration;
use tokio::time::{self, MissedTickBehavior};
use vertx_rs::{Result, TaskHandle, Vertx};

fn heartbeat(vx: &Vertx) -> Result<TaskHandle<()>> {
    let scope = vx.clone();
    vx.spawn(async move {
        let mut ticks = time::interval(Duration::from_secs(5));
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        while scope.until_stopping(ticks.tick()).await.is_some() {
            // 在这里 await 本轮业务，执行完才检查下一轮。
        }
        Ok(())
    })
}
```

- `until_stopping(future)` 在调用时捕获当前部署，外部或跨实例调用捕获目标实例。它在调用方任务内直接等待，支持借用和 `!Unpin`。同轮就绪时停止优先，返回 `None`，释放未完成的 Future。正常完成返回 `Some(output)`。
- 如果当前业务必须完成，把停止检查放在两轮之间。单独停止一个循环可用 `oneshot` 配合 `select!`，在等待 tick 时检查退出信号。仍需在部署排空期限内完成。丢弃任务句柄只分离等待者，`TaskHandle::cancel` 会请求中止整个任务。
- 取消等待或超时会丢弃传入的 Future。先确认操作可安全取消。已投递的消息、已开始的 blocking 和外部副作用不会回滚。无法抢占一次同步 poll。
- 在目标任务里创建计时器，确保已进入带时间驱动的 runtime。跨 runtime 搬运已创建的 Sleep 无法切换其时间驱动。暂停外层测试 runtime 的时钟只影响该 runtime，独立 EventLoop 继续运行。用 `start_paused`、`advance` 验证纯时间逻辑，跨线程测试用通道同步。

[定时延迟回复示例](examples.md#deferred_reply定时延迟回复) · [定时广播示例](examples.md#timers定时广播)

| 配置 | 默认 |
|---|---|
| EventLoop 线程数 | 2 × available_parallelism()，builder 可覆盖 |
| Worker 与 blocking 共用的 OS 线程数 | 20，worker_threads 可覆盖 |
| 消费者邮箱容量 | 256 条，可用 `ConsumerOptions::with_capacity` 配置 |
| 消费者处理顺序 | 每订阅默认串行，显式设置 `with_max_in_flight(n)` 可重叠 |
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
