# 04　WARN 写入空设备，为什么发消息还是慢

[返回目录](README.md) · [下一篇，串行异步 Handler](05-serial-handler.md)

**只安装日志订阅器也可能让发送变慢。** 旧版在消息入队前捕获发送方日志上下文，消费者在处理时恢复它。即使没有输出一行日志，也要付出这部分成本。现在日志跟随接收任务，EventBus 只传业务数据。

## 当前实现

```text
任务 A 发送 → Message { body, headers } → 任务 B 处理
日志归 A                                 日志归 B
```

没有消息头时，[消息信封](../../src/eventbus/envelope.rs)只保存正文和一个空指针。发消息不检查日志订阅器，不分配追踪 ID，也不计时。受管任务依然为每次 poll 和 drop 恢复自己的日志上下文。需要跨服务关联时，由应用显式附上 [correlation-id](../../examples/deferred_reply.rs)。

## 删除逐消息追踪后的复测

对照 `fdf8dbe` 和删除后的工作树。使用 [messaging](../../benches/messaging.rs) 的 `sample(true, 1)`，临时将单向消息数设为 150,000、串行请求数设为 10,000，入口安装对应订阅器。每组交替启动 5 对 Release 进程，每进程预热 1 轮、记录 3 轮。表中是各组 15 轮的中位数。吞吐单位为万条/秒，请求列为每轮平均往返耗时的中位数。

| 日志配置 | 同步 Handler 改前 → 改后 | 手动 Receiver 改前 → 改后 | 串行请求 μs 改前 → 改后 |
|---|---:|---:|---:|
| 无订阅器 | 793.5 → 817.5 | 730.6 → 797.0 | 12.39 → 12.65 |
| WARN 空写入 | 539.6 → 819.4 | 677.4 → 798.1 | 12.42 → 12.74 |
| DEBUG 空写入 | 171.4 → 813.5 | 178.1 → 786.6 | 13.43 → 12.67 |

单向发送收益最明显。无订阅器和 WARN 下，串行请求各慢了约 0.25 和 0.32 μs。单向吞吐不能预测请求延迟。另跑 5 个独立的 `messaging -- gate` 进程，两条路径都达到了同轮 mpsc 的 80% 门槛。

## 历史实验

以下数据来自更早的优化，当时需要保留发送方的日志上下文，先尝试少分配一次。

### 用空写入器缩小排查范围

保持相同的发送和确认方式，关闭消息计时采样。每个进程只装一种日志订阅器。`WARN` 和 `DEBUG` 都写入 `std::io::sink()`，排除终端和磁盘写入的影响。

| 探索进程 | Receiver / 同轮 mpsc，改前 → 改后 | 同步 Handler / 同轮 mpsc，改前 → 改后 |
|---|---:|---:|
| 无订阅器 | 84.11% → 82.15% | 88.25% → 80.32% |
| WARN | 58.04% → 73.71% | 55.06% → 57.86% |
| DEBUG | 19.62% → 19.68% | 18.84% → 18.20% |

WARN 下仍有明显成本。空写入器不能排除过滤、格式化、上下文传播和分配。当时沿发送入口追到了追踪记录和信封的分配。

### 从分配栈看每条消息带了什么

改前，只要有发送方订阅器，即使没有命中计时采样，也会创建 `Arc<Trace>`。信封还需分配一份元数据来持有它。无订阅器、无采样、无标头的路径原来就能省掉这两份分配。

```text
改前 WARN   Message → Box<Metadata> → Arc<Trace> → 发送方 Dispatch
改后 WARN   Message → Box<Metadata> → 发送方 Dispatch
```

用 2,048 条单向消息对照同步 Handler，先减去同一版本无订阅器进程的固定成本，估算额外分配。

| 版本 | WARN 进程 | 无订阅器进程 | 每条额外分配 |
|---|---:|---:|---:|
| 改前 | 4,492 次 | 405 次 | (4492 − 405) / 2048 ≈ 2 |
| 改后 | 2,432 次 | 382 次 | (2432 − 382) / 2048 ≈ 1 |

### 用类型表达两种传播需求

```rust
pub(super) enum Incoming {
    Dispatch(tracing::Dispatch),
    Shared(Arc<Trace>),
}
```

```text
单向消息
  ├─ 没有发送方订阅器，也未命中采样 → 不附加追踪记录
  ├─ 有订阅器，未采样，DEBUG 全局关闭 → 只携带 Dispatch
  └─ 命中采样，或需创建消息 Span      → 共享 Trace
```

- `Dispatch` 决定日志交给哪个订阅器。即使两端都只接收 WARN，也可能写到两个不同的地方。
- `Span` 表达一段工作的追踪关系。若排队期间过滤配置改变，接收端会重新判断是否创建处理 Span。
- 计时记录要关联入队、出队和处理阶段。请求还要关联回复，有追踪需求的请求继续走共享记录路径。

第一次改完，WARN 分配下降，普通消息门禁却 **0/5**。后来把不常走的追踪构造移到单独的函数，普通发送先判断是否存在订阅器或观测配置。中间仍有一组只过 4/5，最终五个进程全部通过。上表也保留了无订阅器路径的下降。减少某种配置里的分配后，仍需测默认路径。

## 练习　两端使用不同日志订阅器时，WARN 应该写到哪里

发送方写入 A，接收方写入 B。旧版要求处理消息期间的 WARN 进入 A，因此关掉 DEBUG 仍要传递 Dispatch。现在回调、挂起恢复和取消析构都在 B 中记录。日志级别只影响过滤，日志归属由任务决定。

```sh
cargo bench --locked --bench messaging -- explore
VERTX_BENCH_LOG=warn cargo bench --locked --bench messaging -- explore
VERTX_BENCH_LOG=debug cargo bench --locked --bench messaging -- explore
cargo bench --locked --bench messaging_load -- logging
cargo test --test integration tracing_propagation
```

当前 `logging` 只对照 mpsc 与固定地址同步 Handler。上面的命令可用来复查订阅器对单向消息的影响。

[收发日志归属测试](../../tests/integration/tracing_propagation.rs) · [正式门禁和探索测试的区别](00-measurement.md)
