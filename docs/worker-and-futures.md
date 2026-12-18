# 原生 Worker 调度与 Future 组合

[返回文档索引](index.md)

```text
Future wake → 合并重复通知 → 所属 Context 就绪队列
                                ↓
                         共享 FIFO 就绪队列
                                ↓
                   空闲 OS Worker 执行一次 poll
                     ├─ Pending：释放线程与 Context
                     └─ Ready / abort：析构后通知完成
```

- 实现 `WorkerVerticle`，再用 [`deploy_worker`](../examples/deployment_management.rs) 部署。`start` 借用 `&WorkerContext`，需要异步清理时实现 `stop`。对象和生命周期 Future 均需 `Send`。
- 每个 Context 同时只有一个队列执行权，每次 poll 后重新排到共享队尾，避免单个 Context 连续独占。
- Context 首次进入就绪队列或新提交 blocking 时通知一个 Worker。已有执行权的 Context 回到队尾时，当前 Worker 会继续从队首取活。开始关闭和关闭期间最后一个任务退出时唤醒全部等待线程。
- poll 中发生 wake，记录为再次就绪；已入队任务不重复入队，完成后的迟到 wake 被忽略。
- 执行器持有全部存活任务，包括 Pending 状态；取消在所属 Worker 的 Context 执行权下完成析构。
- Future 和 blocking 共用线程。同 Context 的有序队列独立于普通 poll 执行权，仅将队首交给 Worker。`ctx.spawn_blocking(f)?.await?` 等待期间会让出线程。自等待规则见[阻塞工作](timers-and-config.md#阻塞工作)。
- 如果 blocking 闭包占用了实例唯一的 Worker，同步等待同池尚未完成的普通 Future 或 blocking 会得到 `JoinError::WouldDeadlock`。两条路径共用[单 Worker 判断](../src/context/blocking.rs)，有序 blocking 还检查是否在等待同一队列。拒绝等待不会撤销任务。用 `&mut handle` 轮询后可把原句柄交给外部等待。多线程池也可能被互相等待的闭包占满，业务应在异步代码里等待结果。
- Worker 每次 poll 进入分配的 EventLoop runtime Handle，Tokio 仅提供 IO/Timer 注册和驱动。
  Handle::enter 不推进 Future，也不创建 Worker Tokio runtime。实际 Future 调度由原生池完成。
- 原生线程池只提供普通 Future 执行环境，不提供 Tokio 多线程任务环境特有的 block_in_place 等保证。
  复用 `ctx.handle()` 向原 Context 提交 Send 任务。裸 `tokio::spawn` 使用所进入的 Tokio runtime，归 Tokio 管理。
- 内部就绪队列不额外设置总容量；每个任务最多保留一个就绪通知。EventBus 的消费者队列默认容量为 256，可单独配置。
  这不是全局任务数量上限，不承诺更高吞吐量。

直接使用已有 futures 库，不定义 Java 风格 Future/Promise 门面：

| 需求 | Rust API | 结束条件 |
|---|---|---|
| 全成功 | try_join! / try_join_all | 全成功，或遇错提前返回 |
| 全结束并收集结果 | join! / join_all | 全部结束，保留逐项 Result |
| 任意成功 | select_ok | 首次成功；只有全失败才失败 |
| 任意最先完成 | select! / select_all | 首次结束，无论成功或失败 |

普通 Rust Future 是惰性的，必须被 await/poll 才会推进；组合器不自动创建线程，也不改变当前 Context。
组合器提前返回并丢弃剩余普通 Future，会停止继续 poll；已提交的外部 IO 不保证被撤销。
已提交任务独立运行。丢弃 `TaskHandle` 只分离等待者，取消时调用 `abort()` 或停止所属部署。
select_ok 返回的剩余 Future 由调用方决定继续等待或丢弃。空集合及 Unpin 等约束遵循 futures 原始 API。

## 相关主题

[执行模型与 Context](execution-model.md)、[Tokio Time 与配置](timers-and-config.md)。
