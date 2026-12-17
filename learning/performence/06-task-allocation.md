# 06　每个任务怎样少分配一次

[返回目录](README.md) · [下一篇，EventLoop 批量领取](07-command-batching.md)

**先把一条提交路径上的每层包装画出来。** 本地提交和跨线程回派都少了一次分配，删掉的却是两个不同的对象。

## 从分配栈区分两条路径

给每条路径单独启动进程，提交 2,000 个返回整数的任务，等待全部结果。下表只比较精简包装前后，即 P4 → P5。

| 提交方式 | 可见分配次数 | 累计申请字节 |
|---|---:|---:|
| 本地 `ctx.spawn` | 12,358 → 10,356 | 2,294,011 → 2,311,371 |
| 外部通过 `context_handle.spawn` 回派 | 22,392 → 20,388 | 3,595,299 → 3,482,331 |

两行分别少了 2,002 和 2,004 次，接近任务数。沿 [Context 提交](../../src/context/spawn.rs) 和 [EventLoop 派发](../../src/eventloop.rs) 往下看，找每次提交都会执行的 `Arc::new` 和 `Box::pin`。

## 本地提交，取消句柄已经可以共享

```text
改前  AbortHandle → Arc<dyn TaskControl> → Tokio AbortHandle → Tokio 任务
改后  AbortHandle → Control::Tokio       → Tokio AbortHandle → Tokio 任务
```

原来 [ManagedTask::from_tokio](../../src/task/managed.rs) 会调用 `Arc::new(handle.abort_handle())`。Tokio 的取消句柄本身就能克隆。新版用枚举区分它和框架自己管理的控制对象。

```rust
#[derive(Clone)]
enum Control {
    Tokio(tokio::task::AbortHandle),
    Managed(Arc<dyn TaskControl>),
}
```

创建时直接写 `Control::Tokio(handle.abort_handle())`。Worker、跨线程回派等仍需自定义取消行为的路径继续使用 `Managed`。原有的取消和自等待检查保留。

## 跨线程回派，确认究竟谁需要固定

命令工厂返回 [TracedFuture](../../src/task/trace.rs)。它已经用 `Pin<Box<F>>` 固定了内层 Future。搬动外层包装时，堆上的内层 Future 仍然待在原地址。

```text
改前  LocalTask → Pin<Box<TracedFuture>> → Pin<Box<F>>
改后  LocalTask → TracedFuture           → Pin<Box<F>>
```

所以只移除 [LocalTask](../../src/eventloop/task.rs) 自己增加的一层装箱。下面的 `F` 是 `LocalTask` 接收的外层包装类型。

```diff
- future: Option<Pin<Box<F>>>,
+ future: Option<F>,

- future: Some(Box::pin(future)),
+ future: Some(future),
```

内部轮询增加 `F: Unpin` 约束，用 `Pin::new(future).poll(cx)` 轮询外层包装。用户的 Future 仍然可以是 `!Unpin`。跨线程命令依然在目标 EventLoop 创建本地任务，用户状态析构后才发布完成。

## 练习　少分配一次是否就更省内存、更快

**答案**　看表中第一行。本地分配次数减少，累计申请字节却略增，采样峰值同为 4,592 KiB。分配次数、字节数和运行时间要分开判断。

| 1 条 EventLoop、1 万个本地任务 | 提交 ms | 回收 ms |
|---|---:|---:|
| 只比较 P4 → P5 | 6.159 → 6.219 | 5.535 → 5.617 |
| 比较整轮改动前后 | 7.146 → 5.884 | 6.431 → 5.140 |

整轮改动在 4 条 EventLoop 下回收从 13.272 降到 2.884 ms，其中也有[诊断写入分片](02-diagnostics.md)等改动。只看 P4 → P5，能直接确认的收益是少分配。

```sh
VERTX_BENCH_PROFILE=local cargo bench --locked --bench execution
VERTX_BENCH_PROFILE=scope cargo bench --locked --bench execution
cargo bench --locked --bench runtime
cargo test --lib eventloop::tests
```

前两条命令用于配合分配工具。检查正确性时重点看[取消与析构测试](../../src/eventloop/tests.rs)和[任务先完成、句柄后绑定的测试](../../src/scope/tests.rs)。[延伸阅读，Arc 应该放在哪一层](../insight.md)。
