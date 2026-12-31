# 01　为什么加 Worker 反而变慢

[返回目录](README.md) · [下一篇，诊断分片](02-diagnostics.md)

> 本文记录旧版 Worker 调度器的性能实验。复现时请使用 `9fb221a`，当前版本已移除该调度器和对应基准。

**发通知前先问，叫醒的线程能做什么工作？** 同一个 Worker Context 的普通任务只能串行执行。即使它积压了 1,500 个任务，同一时刻也只有一个 Worker 可以执行它们。

## 从反常的曲线找到通知位置

固定一个 Context，批量提交 1,500 个立即返回整数的任务，等所有句柄完成。只增加线程数。下面是整轮对照。

| Worker 数 | 改前，万任务/s | 改后，万任务/s |
|---:|---:|---:|
| 1 | 36.54 | 41.57 |
| 4 | 33.12 | 110.43 |
| 20 | 5.17 | 103.28 |

原实现从 4 个线程增加到 20 个，业务并行度没变，吞吐却大幅下跌。沿着 [Scheduler](https://github.com/stream-iori/vertx-rs/blob/9fb221ac521f1db769768691d54ee8ba69714afc/src/worker_pool/scheduler.rs) 的 `enqueue → run_lane → task_finished` 搜索 `notify_one` 和 `notify_all`，再追到 `next_dispatch` 里等待条件变量的地方。

```text
一个任务完成 → notify_all → 多个线程醒来，轮流取得调度锁
                                  ├─ 队首有工作 → 取走
                                  └─ 队列为空且仍在运行 → 重新等待
```

在临时副本里给两种通知分别计数。再在 `Condvar::wait` 返回并重新取得锁后，统计队列仍为空且未关闭的次数。这样能区分发出了几次通知和实际发生了几次空唤醒。

```rust
// 实验插桩，两个计数器只放在临时副本的 State 里
state = self.available.wait(state).unwrap();
state.wake += 1;
if state.ready.is_empty() && !state.closing {
    state.empty += 1;
}
```

| 20 Worker、1 Context | 改前 | 改后 |
|---|---:|---:|
| `notify_one` 调用 | 3,007 | 3 |
| `notify_all` 调用 | 1,504 | 2 |
| 空唤醒 | 14,352 | 1 |
| 调度锁累计取锁耗时 | 17.57 ms | 1.16 ms |

一次广播能叫醒多个线程。计数包含运行时启动和关闭，通知总数不能直接当作业务任务数。空唤醒也可能来自其他线程先取走了任务，要结合下面的分步实验判断原因。

## 把通知放回状态变化处

```diff
 lane.ready_tasks.push_back(task);
 if !lane.scheduled {
     lane.scheduled = true;
     state.ready.push_back(Dispatch::Context(id));
+    self.available.notify_one();
 }
-self.available.notify_one();
```

`scheduled` 同时覆盖已排队和正在执行。运行中的 Context 再有任务时，当前 Worker 完成本轮后会把它放回共享队尾，自己继续从队首取活。这个动作没有增加可并行执行的 Context。新的 blocking 工作仍会单独通知。

再看完成路径。原版每次删除任务后都广播。改后只在关闭期间最后一个存活任务退出时广播。开始关闭时的那次广播也保留。

```rust
let mut state = self.state.lock().unwrap();
let task = state.live_tasks.remove(&id);
let last = state.closing && state.live_tasks.is_empty();
drop(state);
drop(task);
if last {
    self.available.notify_all();
}
```

判断最后一个任务和移除登记共用一把锁。释放锁后再释放任务，避免析构触发其他调度操作时重入这把锁。

## 哪一步贡献最大

| 同一负载，依次叠加改动 | 万任务/s |
|---|---:|
| 原实现 | 5.17 |
| 只在 Context 新进入就绪队列时通知 | 6.77 |
| 当前 Worker 重新排队时省去通知 | 8.54 |
| 取消正常完成时的全员广播 | 97.16 |

最后一步贡献最大。整轮合入后测得 103.28 万任务/s，约为基线的 20 倍。换成 **4 Worker、4 Context**，吞吐从 40.94 到 48.11 万任务/s，约提升 17.5%。这两个倍率各有适用条件。

## 练习　能否把一直有活的 Context 留给当前线程

如果 A 每次 poll 都唤醒自己，B 已经在等，直接继续执行 A 会让 B 等多久？

**答案**　A 可能一直占用唯一的 Worker。保留每次一个 poll 和共享 FIFO，A 回队尾后让 B 先执行。关闭时还要验证 Pending 的任务能再次醒来，最后所有线程都能退出。

```sh
cargo bench --locked --bench execution -- worker
cargo test --lib worker_pool::tests
```

[公平性与关闭测试](https://github.com/stream-iori/vertx-rs/blob/9fb221ac521f1db769768691d54ee8ba69714afc/src/worker_pool/tests.rs) · [Worker 调度约定](https://github.com/stream-iori/vertx-rs/blob/9fb221ac521f1db769768691d54ee8ba69714afc/docs/worker-and-futures.md) · [阶段数据](../../todo/runtime-performance.md#p1-worker)
