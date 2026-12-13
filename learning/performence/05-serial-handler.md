# 05　异步回调立即完成时，消费循环做了什么

[返回目录](README.md) · [下一篇，任务包装](06-task-allocation.md)

**先把异步回调按挂起次数分组。** 一个 `async` 回调可以在第一次 poll 就完成，也可能在处理期间等待多次。两种情况共用一条消费循环，改动要对两者分别验证。

## 怎样隔离消费循环的开销

在 [异步延迟基准](../../benches/messaging_load.rs) 里搜索 `async_latency`。给回调一个计数器，每次返回 `Pending` 前主动唤醒自己。这样能控制挂起次数，避免把网络或定时器的等待混进比较。

下表只对比修改消费循环之前和之后，即 P3 → P4。三组交替进程，每组预热一轮、采样五轮。延迟包含排队。

| 挂起次数 | 在途上限 | 吞吐，万条/s | p99，µs |
|---:|---:|---:|---:|
| 0 | 1 | 559 → 576 | 55.50 → 50.33 |
| 1 | 1 | 196 → 196 | 154.25 → 152.25 |
| 3 | 1 | 77.5 → 78.7 | 372.21 → 370.21 |
| 1 | 16 | 359 → 354 | 85.67 → 86.75 |

拿掉逐条计时再测一次，立即就绪路径从 557 提高到 579 万条/s。最后一行是未改的显式并发路径，提供一组观察测量波动的对照。

## 对照两版代码

在 [run_subscription](../../src/eventbus/consumer.rs) 中，默认串行异步分支只需要同时关心一条在途工作和一个注销信号。旧版已经用 `biased` 让工作优先。

```rust
let mut work = std::pin::pin!(operation.run());
tokio::select! {
    biased;
    result = &mut work => result,
    () = &mut cancel => {
        let result = inbox.cancellation_result();
        inbox.finish_receiving().await;
        return result.and(work.await);
    }
}
```

新版把这个固定顺序直接写进 `poll_fn`。沿用当前消费任务的 `cx`，每次进入闭包只 poll 一次 `work`。

```rust
let mut work = std::pin::pin!(operation.run());
let completed = poll_fn(|cx| {
    if let Poll::Ready(result) = work.as_mut().poll(cx) {
        return Poll::Ready(Some(result));
    }
    cancel.as_mut().poll(cx).map(|()| None)
})
.await;
```

```text
poll 同一个 work
  ├─ Ready(result) → Some(result) → 处理结果，随后才取下一条
  └─ Pending       → poll 注销信号
                      ├─ Pending → 等唤醒，下次仍先 poll work
                      └─ Ready   → None → 清空队列，再等 work 结束
```

这里的 `None` 代表收到了注销信号。`Some(Err(...))` 代表工作返回错误，两者要分开处理。`pin!` 保证挂起后继续使用原来的 Future。作用域恢复、异常捕获和析构仍由 [Operation::run](../../src/eventbus/message_processing.rs) 负责。

旧版在工作立即完成时也能优先返回。实验证明这段专用代码在本负载下更快，无法据此推断所有 `select!` 都慢。

## 练习　为什么注销时先清空队列

设 A 正在处理，B 还排在同一邮箱里。A 等待一个只有 B 的回复句柄被释放后才能完成的信号。若先等待 A，再丢弃 B，会发生什么？

**答案**　A 等 B，清理流程又等 A。先停止接收并释放缓冲请求，B 的回复句柄才有机会关闭。最后等待原来的 A，保留它已经完成的工作和清理结果。

```sh
cargo bench --locked --bench messaging_load -- async
cargo test --test integration serial_handler_keeps_the_same_future_across_wakes
cargo test --test integration unregister_drains_only_one_subscription
```

[反复唤醒与串行顺序测试](../../tests/integration/eventbus/consumer.rs) · [注销测试](../../tests/integration/typed_request.rs) · [消费循环语义](../../docs/eventbus.md#消费循环)
