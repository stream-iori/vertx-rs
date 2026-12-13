# 从一次 Rust 运行时优化学性能排查

**第一次读，建议先看 [01 为什么加线程反而变慢](01-worker-wakeup.md)。** 把 20 个 Worker 改成 1 个就能缓解问题。为什么最后保留了 20 个 Worker，只改了三处通知？这篇沿着计数器和代码找答案。

## 按现象找案例

| 你观察到什么 | 从哪里查起 | 这一篇教什么 |
|---|---|---|
| 同一个场景两次跑出来差很多 | [00 怎么做前后对照](00-measurement.md) | 固定变量、交替运行、读懂 p99 |
| 加线程后短任务更慢 | [01 Worker 唤醒](01-worker-wakeup.md) | 数空唤醒，判断谁真的有活可做 |
| 多个 EventLoop 一起跑，总吞吐反而下降 | [02 诊断分片](02-diagnostics.md) | 拆开任务状态、统计计数和线程记录 |
| 一个任务挂起一万次，就分配一万次 | [03 Waker 复用](03-waker.md) | 用 `will_wake` 判断复用，用 `Weak` 处理迟到唤醒 |
| WARN 日志写入空设备也变慢 | [04 日志与采样](04-message-tracing.md) | 分清发送方日志、Span 和计时的成本 |
| 回调立即完成，异步路径仍然更慢 | [05 串行异步 Handler](05-serial-handler.md) | 读懂 `poll`、固定位置和注销顺序 |
| 每次创建任务都要分配好几次 | [06 任务包装](06-task-allocation.md) | 找出重复的 `Arc` 和 `Pin<Box<_>>` |
| 多线程突发提交，队尾等得久 | [07 EventLoop 批量领取](07-command-batching.md) | 分开控制每批大小和主动让出的间隔 |
| 广播订阅者越多，标头复制越贵 | [08 广播标头](08-broadcast-headers.md) | 用所有权转移省掉最后一次深拷贝 |
| 某个测试快了，另一个却变慢 | [09 哪些方案没采用](09-tradeoffs.md) | 对比命中、未命中、峰值内存和接口代价 |

## 怎么用这组笔记

```text
先挑一个现象 → 猜一个可以数出来的原因 → 看改前代码
                                         ↓
换一种负载再验证 ← 检查取消和关闭 ← 只改一个地方
```

- **学 Rust 异步**　按 [03](03-waker.md) → [05](05-serial-handler.md) → [06](06-task-allocation.md) 读。先理解谁负责唤醒，再看 Future 为什么要固定。
- **学并发调优**　按 [01](01-worker-wakeup.md) → [02](02-diagnostics.md) → [07](07-command-batching.md) 读。分别观察无效通知、共享锁和排队。
- **学如何做取舍**　按 [00](00-measurement.md) → [08](08-broadcast-headers.md) → [09](09-tradeoffs.md) 读。先弄清指标，再决定能不能接受代价。

各篇末尾有一个小练习和参考答案。Rust 片段节选或简化自仓库，省略外围类型与错误处理。Shell 命令在仓库根目录执行。

想自己找出改了哪几行，可以把下面的路径换成各篇链接的源码文件。第一条读基线，第二条对照当前工作树，都不会改动文件。

```sh
git show 6d5195a:src/worker_pool/scheduler.rs
git diff 6d5195a -- src/worker_pool/scheduler.rs
```

## 数字适用的范围

实测于 2026-12-12 至 13 日，Apple M4、macOS 27.2.1、Rust 1.100.0、Tokio 1.54.1。基线是 `6d5195a`，改后是本轮工作树。机器未独占。

**阶段对照**只比较相邻改动或单个原型。**整轮对照**包括多项改动。分配和锁在独立进程采样，不能用这些进程的耗时推算正常吞吐。

[完整实验记录](../../todo/runtime-performance.md#实施与验收记录) · [基准参数](../../docs/testing.md#性能基准) · [运行时执行模型](../../docs/execution-model.md)
