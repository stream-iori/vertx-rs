# Tokio Time 与配置

[返回文档索引](index.md)

时间直接用 `tokio::time`。由谁轮询 Future 决定代码恢复在哪个线程，时间驱动只负责到期唤醒。

| 任务位置 | 到期后在哪里继续执行 |
|---|---|
| 普通部署、同一 Context 上的 `ctx.spawn` | 原 EventLoop 线程，可跨 await 保留 `Rc` |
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
use vertx_rs::{Result, task::TaskHandle, EventLoopContext};

fn heartbeat(ctx: &EventLoopContext) -> Result<TaskHandle<()>> {
    let context_handle = ctx.handle();
    ctx.spawn(async move {
        let mut ticks = time::interval(Duration::from_secs(5));
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        while context_handle.run_until_stopping(ticks.tick()).await.is_some() {
            // 在这里 await 本轮业务，执行完才检查下一轮。
        }
    })
}
```

- `run_until_stopping(future)` 在调用时捕获当前部署，外部或跨实例调用捕获目标实例。它在调用方任务内直接等待，支持借用和 `!Unpin`。同轮就绪时停止优先，返回 `None`，释放未完成的 Future。正常完成返回 `Some(output)`。
- 如果当前业务必须完成，把停止检查放在两轮之间。单独停止一个循环可用 `oneshot` 配合 `select!`，在等待 tick 时检查退出信号。仍需在部署排空期限内完成。丢弃任务句柄只分离等待者，`TaskHandle::abort` 会请求中止整个任务。
- 取消等待或超时会丢弃传入的 Future。先确认操作可安全取消。已投递的消息、已开始的 blocking 和外部副作用不会回滚。无法抢占一次同步 poll。
- 在目标任务里创建计时器，确保已进入带时间驱动的 runtime。跨 runtime 搬运已创建的 Sleep 无法切换其时间驱动。暂停外层测试 runtime 的时钟只影响该 runtime，独立 EventLoop 继续运行。用 `start_paused`、`advance` 验证纯时间逻辑，跨线程测试用通道同步。

[Tokio 定时器与线程亲和性](../examples/event_loop_affinity.rs) · [定时延迟回复示例](examples.md#延迟回复) · [定时广播示例](examples.md#定时广播)

| 配置 | 默认 |
|---|---|
| EventLoop 线程数 | Linux 默认按可用并行度创建，其他平台取两倍。可用 `event_loop_threads` 覆盖 |
| EventLoop CPU 绑定 | Linux 默认 `CpuAffinity::Auto`，其他平台默认 `CpuAffinity::Disabled` |
| Worker 线程数 | 4，`worker_threads(n)` 仅控制 Worker Future |
| 默认阻塞池 | 16 条线程，最多 128 个未完成任务，允许并行 |
| 具名阻塞池 | 按配置额外创建，每个池独立限制线程和任务总数 |
| 消费者邮箱容量 | 256 条，可用 `ConsumerOptions::with_queue_capacity` 配置 |
| 消费者处理顺序 | 同步回调逐条执行。异步默认不限并发，`with_max_concurrency(1)` 逐条完成 |
| 请求 timeout | 30 秒 |
| [阻塞检测](diagnostics.md#阻塞检测) | 每秒扫描一次，EventLoop 阈值 2 秒，Worker 和 blocking 阈值 60 秒 |

## EventLoop 线程与 CPU 绑定

用 `vertx_rs::runtime::CpuAffinity` 配置整组 EventLoop。显式设置的 `event_loop_threads(n)` 始终优先，`n` 必须大于零。

| 平台与选项 | 未指定线程数时 | CPU 绑定 |
|---|---|---|
| Linux，`Auto` | P，成功读取允许的 CPU 集合时至多取集合大小 | 按允许的逻辑 CPU 编号循环分配 |
| Linux，`Disabled` | 2 × P | 保留系统调度 |
| 其他平台，任一选项 | 2 × P | 保留系统调度 |

P 取 `std::thread::available_parallelism()` 的估算值，获取失败时取 1。容器的 CPU 时间配额会影响可用并行度，允许执行的 CPU 编号由亲和性掩码决定。例如允许 CPU 1、3 且 P 为 1 时，默认只创建一条 EventLoop 并绑定到 CPU 1。

```rust
use vertx_rs::{Vertx, runtime::CpuAffinity};

let vertx = Vertx::builder()
    .event_loop_cpu_affinity(CpuAffinity::Disabled)
    .event_loop_threads(4)
    .build()?;
// 在这里部署服务并等待应用的停止信号。
vertx.close().await?;
```

对比绑核前后的性能时，两组都显式指定相同的线程数。实际映射可运行 [event_loop_affinity](../examples/event_loop_affinity.rs) 查看。

## 阻塞工作

同步文件读写或第三方库调用用 `ctx.spawn_blocking(f)?.await?`。需要隔离不同业务时，启动前注册具名池。

```rust
use vertx_rs::{Vertx, runtime::BlockingPoolOptions};

let vertx = Vertx::builder()
    .worker_threads(4)
    .default_blocking_pool(BlockingPoolOptions::new(16, 128))
    .blocking_pool("writer", BlockingPoolOptions::new(2, 32).with_ordered(true))
    .build()?;

let ctx = vertx.new_context()?;
let writer = ctx.blocking_executor("writer")?;
let job = writer.spawn(|| std::fs::write("output.txt", "done"))?;
job.await??;
vertx.close().await?;
```

| 关心的问题 | 执行规则 |
|---|---|
| 线程与容量 | `new(threads, max_tasks)` 要求线程数大于零，任务上限至少等于线程数。16 条线程和 128 个名额表示满负荷运行 16 个时，最多还有 112 个等待 |
| 过载 | 运行、就绪排队和有序等待合计占用名额。池满立即返回 `VertxError::Overloaded { pool, max_tasks }`，不会让调用线程执行闭包 |
| 顺序 | 默认可并行。池配置 `with_ordered(true)` 后，同一 Context 在这个池内按提交顺序串行执行。其他池或其他 Context 可以同时执行。等待句柄的顺序不影响调度 |
| 名称 | 区分大小写。空白、包含 NUL、重名及注册保留名 `default` 在构建时返回 `InvalidOptions`。查找未注册的池返回 `BlockingPoolNotFound` |
| 生命周期 | 池随实例创建和回收。丢弃执行器或任务句柄都不取消已提交工作。排队时调用 `abort()` 会在轮到该任务时跳过闭包并释放名额。运行中的闭包要自行返回 |

`ctx.blocking_executor(name)?` 和 `ctx.handle().blocking_executor(name)?` 绑定当前 Context。重复获取同一池仍然共享顺序。跨线程使用可以克隆 `runtime::BlockingExecutor`。部署停止后普通句柄拒绝新工作。

在部署外，先用 `vertx.new_context()?` 创建实例级 Context，再调用 `ctx.blocking_executor(name)?`。有序池只保证同一 Context 内的顺序。每次 `vertx.spawn_blocking(f)?` 都创建独立 Context。

- 单线程阻塞池内等待同池未完成任务、有序闭包等待自己占用的 FIFO 后续任务都会返回 `JoinError::WouldDeadlock`。内层任务已提交，可以交给外部等待。跨池循环依赖仍可能死锁，优先在异步代码中等待。
- 停止回调用 `StopContext` 向默认池或具名池提交清理工作，和普通任务共用限额。其他部署占满池时，清理任务也可能被拒绝。应用需要隔离时可以事先配置专用具名池。
- 阻塞池只隔离线程和队列，CPU、内存及外部服务仍共享。直接使用 `tokio::task::spawn_blocking` 不受这些池的容量和部署管理。

[默认池示例](../examples/spawn_blocking.rs) · [有序写入示例](../examples/ordered_blocking.rs)

## 关闭选项

用 `Vertx::builder().shutdown_options(options)` 设置关闭选项。

| `ShutdownOptions` 配置方法 | 默认 | 控制范围 |
|---|---|---|
| `with_task_drain_timeout(duration)` | 500 毫秒 | 作用域关闭时让受管任务协作退出的期限。零表示立即请求中止，清理仍等任务退出 |

用 `tokio::time::timeout` 设置单次调用的等待期限。超时后后台清理继续，用 `wait_stopped()` 或 `wait_closed()` 读取最终结果。TCP 的 `grace` 从发起时计时，控制连接排空截止点。排空到期后，框架请求中止剩余连接，再等清理完成。 [生命周期](lifecycle.md#关闭实例与服务)

## 工具链与依赖

项目要求 Rust 1.100.0 或更高版本，使用 Edition 2024 和 Cargo resolver 3。库版本为 0.3.0。
资源用 `Vertx::builder()` 创建。配置对象用 `Options::default().with_xxx(value)` 设置，`xxx()` 读取。Builder 和 Options 都标记 `must_use`，避免丢弃配置结果。
直接依赖最低版本为 Tokio 1.54.0、tokio-util 0.7.20、thiserror 2.0.21、
futures 0.3.34、dashmap 6.2.1、tracing 0.1.44。示例和测试使用 tracing-subscriber 0.3.23 的 env-filter/json，核心示例使用开发依赖 tracing-appender 0.2.5 在后台写日志。
Linux 额外使用 rustix 1 的 thread 特性，通过安全接口读取和设置当前线程的 CPU 亲和性。
普通依赖启用 Tokio rt/sync/macros/time/net，开发依赖启用 full/test-util。生命周期使用原生 Future trait 签名。
测试使用 rstest 0.28.0，关闭默认特性；参数化和 fixture 只影响开发依赖，不向库引入额外计时器或执行器。
Cargo.lock 沿用库项目的忽略策略；这里记录最低版本，不承诺后续解析始终锁定到同一组补丁版本。

## 相关主题

[执行模型与 Context](execution-model.md)、[原生 Worker 调度与 Future 组合](worker-and-futures.md)。
