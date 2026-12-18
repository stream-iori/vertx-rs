# 03　一个任务唤醒一万次，为什么要分配一万次

[返回目录](README.md) · [下一篇，日志与采样](04-message-tracing.md)

**目前默认使用执行器传入的 Waker，无需包装。** 以下实验记录的是启用任务详情时仍使用的优化。只给拿到详情名额的任务分配阶段状态。

**同一个任务多次被轮询时，可以复用指向同一唤醒目标的包装对象。** 单任务自唤醒 10,000 次，诊断 Waker 的分配从 **10,001 次降到 1 次**。

## 先分清 poll 和 wake

- `poll` 是执行器来问 Future 这次能否完成。
- `Pending` 表示暂时不能完成。Future 通常会把 Waker 交给正在等待的资源。
- `wake` 通知执行器这个任务又有机会推进。执行器稍后再来 poll。

开启任务详情后，框架需要区分正在等待和已经就绪，于是在执行器的 Waker 外包了一层 `ReadyWake`。用户代码唤醒它时，它先标记就绪，再转发给原 Waker。

```text
执行器给出 Waker → 框架包装 → 交给用户 Future
                                      │
                         定时器到期或主动 wake
                                      ↓
执行器重新调度 ← 原 Waker ← 先标记任务 Ready
```

## 如何发现分配跟着 poll 走

[自唤醒基准](../../benches/runtime/probes.rs) 只创建一个任务，每次先自唤醒并返回 `Pending`，下一次 poll 才继续。最后还要有一次 poll 返回 `Ready`。查看分配栈时，`TaskRecord::waker` 下的次数恰好等于 10,000 + 1。沿栈回到 [ContextFuture::poll](../../src/context/future.rs)，就能看到每轮都会调用这个函数。

改前，开启诊断后每次都创建一个新的 `Arc`。

```rust
waker(Arc::new(ReadyWake {
    original: original.clone(),
    diagnostics: Arc::downgrade(&self.diagnostics),
    stage: Arc::downgrade(&self.stage),
    id: self.id,
}))
```

改后，缓存放在单个 `TaskRecord` 内。下面节选自 [TaskRecord::waker](../../src/diagnostics/task.rs)。

```rust
if let Some(cached) = &self.cached
    && cached.original.will_wake(original)
{
    return Some(waker(cached.clone()));
}
let ready = Arc::new(ReadyWake {
    original: original.clone(),
    stage: Arc::downgrade(state),
});
self.cached = Some(ready.clone());
Some(waker(ready))
```

`will_wake` 返回 `true` 才能确认目标相同。返回 `false` 时保守地换新包装。`cached.clone()` 增加强引用计数，沿用同一块分配。未分配任务详情时返回 `None`，直接用传入的 Context 轮询 Future。

## 怎样验证节省的确实是这层包装

| 同样自唤醒 10,000 次 | 改前 | 改后 |
|---|---:|---:|
| 目标调用栈下的分配 | 10,001 | 1 |
| 整个进程可见分配 | 10,351 | 346 |
| 整个进程累计申请字节 | 1,637,517 | 589,291 |

```sh
VERTX_BENCH_PROFILE=wake cargo bench --locked --bench runtime -- drivers
cargo test --lib reuses_equivalent_wakers_and_forwards_old_wakes_without_reviving_a_task
```

`VERTX_BENCH_PROFILE` 选择单独的采样场景并输出 PID，分配数需要用外部工具采集。第一次采样工具合并了相邻分配和释放，低估了次数。后来在采样进程中保留每次 Waker 的副本，再按调用栈计数。正常测速不保留副本。

### 在 macOS 上找到分配栈

1. 运行 `cargo bench --locked --bench runtime --no-run`，把输出中括号里的可执行文件路径赋给 Shell 变量 `bench`，例如 `bench=target/release/实际路径`。直接运行二进制，才能让 `$!` 指向基准进程。
2. 在同一个终端运行下面的命令。基准输出 `profile complete` 后会停留 5 秒，给 `malloc_history` 读取记录。

```sh
out=$(mktemp -d)
VERTX_BENCH_PROFILE=wake MallocStackLogging=full MallocStackLoggingNoCompact=1 \
    "$bench" drivers >"$out/run.log" 2>&1 &
pid=$!
while kill -0 "$pid" 2>/dev/null && ! grep -q 'profile complete' "$out/run.log"; do
    sleep 0.05
done
malloc_history "$pid" -allEvents >"$out/events"
wait "$pid"
grep '^ALLOC ' "$out/events" | grep 'TaskRecord' | grep -c 'waker'
```

最后一行按符号筛选本轮关注的分配。若结果为零，先打开 `$out/events` 确认有分配栈且包含函数名。没有可读符号时，零次匹配不能证明没有分配。

## 练习　旧 Waker 在任务结束后才被调用怎么办

假设定时器还留着旧包装，任务已经取消。定时器能否把活动任务数从 0 又变回 1？

**答案**　不能。结束时清空阶段记录和缓存。外部包装只通过 `Weak` 指向阶段对象。即便还能升级弱引用，已经结束的阶段也不会被标成就绪。旧包装仍向自己保存的原 Waker 转发通知。另一个细节是 poll 期间发生的 wake 必须保留，`pending()` 只把仍处于 `Polling` 的任务改为 `Waiting`。

[Arc 与 Weak 入门](../rust-arc-weak.md) · [包装、完成与迟到唤醒测试](../../src/diagnostics/task/tests.rs) · [实验记录](../../todo/runtime-performance.md#p2-诊断与-waker)
