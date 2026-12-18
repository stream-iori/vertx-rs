# 02　多个 EventLoop 为什么会在诊断代码里排队

[返回目录](README.md) · [下一篇，Waker 复用](03-waker.md)

**把写得最频繁的数据分开存，把汇总工作留到读快照时。** 前提是调用方允许各字段来自略有差别的采样时刻。

## 默认诊断现在做什么

| 时机 | 默认工作 |
|---|---|
| 任务提交和结束 | 按 TaskId 分片更新活跃数和累计结果 |
| poll、drop 或 blocking | 执行线程写自己的[固定记录](../../src/diagnostics/thread.rs)，结束时标记为空闲 |
| 每秒一次 | 检查线程扫描持续阻塞的操作，EventLoop 阈值 2 秒，Worker 阈值 60 秒 |
| 读取快照 | 汇总分片，采样活跃线程。遇到操作切换就跳过本条样本 |

只有开启任务详情并拿到名额的任务会分配阶段状态、包装 Waker。应用 Span 仍随任务传播，自动创建任务 Span 需要单独开启。具体开关见[诊断配置](../../docs/diagnostics.md)。

## 两步改造的本机复测

使用 [runtime 基准](../../benches/runtime.rs) 的 Release 构建。原版为 `123863d`，第一步 `5641286` 删除高频日志和相关计时，第二步更换默认任务和线程诊断实现。每个场景轮换三个版本的运行顺序，各执行 3 个进程。每进程预热 2 轮，取后 7 轮的中位数，再取三个进程的中位数。

| 默认诊断 | 原版 | 第一步 | 第二步 |
|---|---:|---:|---:|
| WARN 提交 1 万任务，ms | 6.749 | 6.898 | 5.492 |
| WARN 回收 1 万任务，ms | 6.831 | 6.653 | 4.669 |
| DEBUG 提交 1 万任务，ms | 17.199 | 11.232 | 5.565 |
| DEBUG 回收 1 万任务，ms | 18.922 | 9.383 | 4.857 |
| 1 条 EventLoop 自唤醒，万次/s | 284 | 302 | 366 |
| 4 条 EventLoop 自唤醒，万次/s | 783 | 799 | 911 |

提交和回收使用单 EventLoop，日志写入空设备。提交计到所有任务完成首次报到，回收计到释放后所有句柄完成。自唤醒使用 `drivers` 场景，每条 EventLoop 一个任务，主动唤醒 1 万次，没有安装日志订阅器。第一步对 WARN 提交没有明显收益，DEBUG 下差异更大。各阶段包含多项改动，测量无法单独分离某一把锁的成本。

```sh
VERTX_BENCH_LOG=warn cargo bench --locked --bench runtime
VERTX_BENCH_LOG=debug cargo bench --locked --bench runtime
cargo bench --locked --bench runtime -- drivers
```

## 历史实验，先排除业务和网络

以下记录来自更早的分片优化，当时默认诊断仍然包装 Waker 和记录每次调度状态。

每条 EventLoop 只跑一个任务，每个任务用自己的 Waker 主动唤醒 10,000 次。这样反复走 `poll → wake → Pending`，不用等网络或定时器。用默认诊断和关闭诊断做对照。

| 诊断模式 | EventLoop 数 | 改前总吞吐，万次/s | 改后总吞吐，万次/s |
|---|---:|---:|---:|
| 默认 | 1 | 248 | 302 |
| 默认 | 2 | 303 | 540 |
| 默认 | 4 | 197 | 831 |
| 关闭 | 4 | 800 | 991 |
| 开启详情 | 4 | 168 | 850 |

看改前这一列。默认诊断从两条线程加到四条，总吞吐反而降低。四条线程关闭诊断后能跑到 800 万次/s。接下来查每条线程每次 poll 都要写的共享数据。

## 沿着一次 poll 找锁

在 [ContextFuture::poll](../../src/context/future.rs) 里依次找 `record.stage`、`diagnostics().operation`、`record.waker` 和 `record.pending`。旧版有两层锁，任务切换阶段时还要更新实例摘要。线程开始和结束操作也要访问同一个实例状态。

```text
改前  任务 A 的阶段锁 ─┐
      任务 B 的阶段锁 ─┼─→ 实例状态锁 → 更新计数、详情或线程记录
      各线程当前操作 ──┘

改后  任务 A 的阶段锁 → 固定计数分片 ─┐
      任务 B 的阶段锁 → 固定计数分片 ─┼─→ 读取 diagnostics() 时汇总
      线程当前操作    → 线程分片 ─────┘
```

在临时副本给诊断锁的获取过程计时。四条 EventLoop 默认诊断下，累计取锁耗时从 **113.04 ms 降至 4.00 ms**。吞吐表是整轮对照，还包含 [Waker 复用](03-waker.md) 等改动，不能把 4.2 倍的提升全归给一把锁。

## 哪些数据能拆，哪些必须一起改

| 数据 | 做法 | 理由 |
|---|---|---|
| 一个任务的当前阶段 | 保留该任务自己的 `Mutex` | wake、poll 和完成会竞争同一个状态 |
| 活跃、就绪、完成等计数 | 按 TaskId 固定到 8 个分片之一，各自使用原子计数 | 任务移到另一线程后，增减仍落在同一片 |
| 当前线程正在做什么 | 线程本地保存分片编号，片内按 ThreadId 记录 | 嵌套操作退出时能恢复该线程上一条记录 |
| 可选任务详情 | 开启才登记，限制数量，按 TaskId 用 `BTreeMap` 保存 | 读快照时直接按序遍历，省去另一次排序 |

下面两段节选自当时的任务登记和快照读取。任务只在登记时选一次计数分片。

```rust
let counts = self.task_counts[id.0 as usize % SHARDS].clone();
counts.active.fetch_add(1, Relaxed);
```

```rust
for counts in &self.task_counts {
    counts.sample(&mut out);
}
```

`Relaxed` 用于统计单个数值。任务能否执行、停止或释放由各自的同步机制决定。关闭诊断时，代码在创建每任务阶段对象和计时之前返回。

**锁的顺序也要检查。** 快照先锁详情表，再读取单个任务阶段。任务完成时先释放阶段锁，再去详情表删除记录。若持有阶段锁去等详情表，就可能和读快照的线程互相等待。

## 练习　为什么读得少的时候值得这样做

1 万任务时，单 EventLoop 摘要快照从 0.094 增至 0.124 µs，四条 EventLoop 的详情快照从 23.25 降至 11.38 µs。若每秒只读 10 次摘要，单线程这项额外开销是多少？

**答案**　每秒约 0.30 µs。要把它和每秒数百万次状态更新的成本一起算。若业务要求某一瞬间各字段严格相等，需要另行设计一致性机制。判断关闭是否完成应等待关闭结果，不能靠轮询活动计数。

```sh
cargo bench --locked --bench runtime -- drivers
cargo bench --locked --bench runtime
cargo test --lib diagnostics
```

[任务状态](../../src/diagnostics/task.rs) · [快照读取](../../src/diagnostics/snapshot.rs) · [诊断回归测试](../../src/deployment/tests/diagnostics.rs) · [快照语义](../../docs/diagnostics.md)
