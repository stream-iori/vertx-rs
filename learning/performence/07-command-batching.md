# 07　批量领取命令，为什么选 8 条

[返回目录](README.md) · [下一篇，广播标头](08-broadcast-headers.md)

**一次从队列取多少条，与连续处理多少条后让出线程，是两个独立的参数。** 这里每次最多领取 8 条，跨批累计处理 64 条后主动让出。

## 先找出等待发生在哪一段

```text
外部线程调用 context_handle.spawn
  │   任务登记 → 投递命令 → 目标 EventLoop 领取 → 创建本地任务
  └────────────── 基准测量的等待区间 ────────────────────→ 首次 poll
```

在 [dispatch 探针](../../benches/runtime/probes.rs) 中，提交前记录时间，任务第一次执行时读出经过的时间。它包含登记、排队和本地调度。为了判断领取方式的影响，固定其他代码，只替换 [run_commands](../../src/eventloop/thread.rs) 的接收逻辑。

- 低负载组每发 16 条稍作停顿，检查是否为了凑一批而推迟处理。
- 突发组用 1 个或 4 个发送线程合计提交 10,000 个任务，观察 p99。
- 同一条 EventLoop 上同时跑定时器和 UDP 回环，检查命令处理期间其他任务能否继续推进。

## 改前逐条接收，改后复用一块缓冲区

原版每条命令都重新进入 `select!`，在停止信号和 `receiver.recv()` 之间选择。新版保留停止优先级，使用 `recv_many` 把当前可用的命令追加到同一个 `Vec` 中。只有一条时也可以立即返回。

```rust
let mut commands = Vec::with_capacity(RECEIVE_LIMIT);
let mut budget = COMMAND_BATCH;
'dispatch: loop {
    let count = tokio::select! { biased;
        _ = stopped.cancelled() => break,
        n = receiver.recv_many(&mut commands, RECEIVE_LIMIT.min(budget)) => n,
    };
    if count == 0 {
        break;
    }
    for command in commands.drain(..) {
        if stopped.is_cancelled() {
            break 'dispatch;
        }
        command.run();
    }
    budget -= count;
    if budget == 0 {
        budget = COMMAND_BATCH;
        tokio::task::yield_now().await;
    }
}
```

`drain(..)` 取出元素并保留向量容量。若本轮已经处理 61 条，剩余预算只有 3，即使队列里有 100 条，也最多再取 3 条就让出线程。

## 看一组参数，别只看最快的一行

三组交替进程，每组预热一轮、测五轮。延迟列是各轮首次 poll 等待 p99 的中位数。

| 领取上限 | 低负载 µs | 单发送方突发 ms | 四发送方突发 ms | 四发送方万任务/s |
|---:|---:|---:|---:|---:|
| 原版逐条 | 22 | 8.277 | 4.430 | 76.85 |
| **8** | **22** | 7.845 | **4.071** | 79.84 |
| 16 | 22 | 7.869 | 4.348 | 78.49 |
| 32 | 22 | 7.690 | 4.281 | 77.55 |
| 64 | 22 | **7.665** | 4.220 | **80.11** |

64 条的四发送方吞吐略高，8 条的四发送方 p99 最低。选 8 条还要接受一项代价。单发送方的定时器最大延迟中位数从 1.500 增至 1.675 ms，四发送方则从 1.871 降至 1.589 ms。

## 练习　只在取一批之前检查停止够吗

第一条命令在工厂函数里发起停止，同批还有 7 条命令。它们已经离开接收队列，最后关闭队列能清理它们吗？

**答案**　不能只清理接收队列。每条执行前都要检查停止。跳出循环会释放当前命令和 `Drain` 中剩余的命令，随后代码关闭并清空接收队列。两处都在所属 EventLoop 上析构。测试让第一条发出停止信号，再检查后面 80 条命令均被取消，且从未调用它们的工厂。

```sh
cargo bench --locked --bench runtime -- dispatch
cargo test --lib stopping_during_a_batch_cancels_both_buffered_and_queued_commands
```

[关闭回归测试](../../src/eventloop/tests.rs) · [命令析构](../../src/eventloop/task.rs) · [执行模型](../../docs/execution-model.md) · [全部对照数据](../../todo/runtime-performance.md#p6-命令批量领取)

这里的 8 和 64 都不限制队列总长度。生产速度持续超过消费能力时，仍需在业务入口控制并发或使用有界邮箱。
