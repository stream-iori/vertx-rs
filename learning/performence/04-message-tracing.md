# 04　WARN 写入空设备，为什么发消息还是慢

[返回目录](README.md) · [下一篇，串行异步 Handler](05-serial-handler.md)

**先把三件事拆开。** 日志交给谁、是否创建消息 Span、是否记录延迟，分别决定需要携带什么数据。

## 用空写入器缩小排查范围

保持相同的发送和确认方式，关闭消息计时采样。每个进程只装一种日志订阅器。`WARN` 和 `DEBUG` 都写入 `std::io::sink()`，排除终端和磁盘写入的影响。

| 探索进程 | Receiver / 同轮 mpsc，改前 → 改后 | 同步 Handler / 同轮 mpsc，改前 → 改后 |
|---|---:|---:|
| 无订阅器 | 84.11% → 82.15% | 88.25% → 80.32% |
| WARN | 58.04% → 73.71% | 55.06% → 57.86% |
| DEBUG | 19.62% → 19.68% | 18.84% → 18.20% |

WARN 下仍有明显成本。空写入器不能排除过滤、格式化、上下文传播和分配。继续沿 [发送入口](../../src/eventbus/delivery.rs) 追到 [追踪记录](../../src/eventbus/trace.rs) 和 [信封](../../src/eventbus/envelope.rs)。

## 从分配栈看每条消息带了什么

改前，只要有发送方订阅器，即使没有命中计时采样，也会创建 `Arc<Trace>`。信封还需分配一份元数据来持有它。无订阅器、无采样、无标头的路径原来就能省掉这两份分配。

```text
改前 WARN   Envelope → Box<Metadata> → Arc<Trace> → 发送方 Dispatch
改后 WARN   Envelope → Box<Metadata> → 发送方 Dispatch
```

用 2,048 条单向消息对照同步 Handler，先减去同一版本无订阅器进程的固定成本，估算额外分配。

| 版本 | WARN 进程 | 无订阅器进程 | 每条额外分配 |
|---|---:|---:|---:|
| 改前 | 4,492 次 | 405 次 | (4492 − 405) / 2048 ≈ 2 |
| 改后 | 2,432 次 | 382 次 | (2432 − 382) / 2048 ≈ 1 |

## 用类型表达两种传播需求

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

## 练习　能否在 DEBUG 关闭时直接丢掉 Dispatch

**答案**　不能。假设发送方写入 A，接收方写入 B。处理这条消息期间的 WARN 应进入 A，处理完后的接收方日志应回到 B。回调挂起后再次 poll，以及取消时的析构，都要恢复正确的上下文。

```sh
cargo bench --locked --bench messaging -- explore
VERTX_BENCH_LOG=warn cargo bench --locked --bench messaging -- explore
VERTX_BENCH_LOG=debug cargo bench --locked --bench messaging -- explore
cargo bench --locked --bench messaging_load -- logging
cargo test --test integration tracing_propagation
```

最后一项基准把无采样、1/1024、全量、读者停读分开测。停读时本轮丢了 445,904 条**观测记录**，150,000 条业务消息仍全部收到。一条消息可以产生多条记录。

[收发日志归属测试](../../tests/integration/tracing_propagation.rs) · [慢读者测试](../../tests/integration/message_traces.rs) · [正式门禁和探索测试的区别](00-measurement.md)
