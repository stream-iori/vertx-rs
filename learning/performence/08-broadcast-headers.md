# 08　最后一份标头为什么还要克隆

[返回目录](README.md) · [下一篇，未采用的方案](09-tradeoffs.md)

**如果一个值已经归当前函数所有，最后一个使用者就有机会直接接手它。** 两个订阅者、三个标头的广播实验中，只改变最后一份标头的交付方式，吞吐从每秒 169 万次提高到 202 万次。

## 先按数据结构算一遍

用 `git show 495f34c:src/eventbus/delivery.rs` 查看这次实验的广播实现。当前 [Headers](../../src/eventbus/options.rs) 已改为写时复制，下面的深拷贝次数只适用于旧版。

```rust
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Headers(Vec<(String, String)>);
```

用 `x=1、y=2、x=3` 三个非空标头做实验。`Vec` 需要一块元素存储，每个键和值都是独立的 `String`。即使两个键的内容都是 `x`，也要分别复制。

```text
克隆一份 Headers
  ├─ Vec 的元素区           1 次分配
  ├─ 三个非空键的内容       3 次分配
  └─ 三个非空值的内容       3 次分配
                            共约 7 次
```

这是对这组输入的预测。空标头、空字符串或改成共享存储后，需要重新计算。

## 沿着所有权找最后一次使用

旧版从 `DeliveryOptions` 取得整份标头，每个拿到空位的订阅者都克隆一次。循环结束时原件被丢弃。

```text
两个候选都拿到空位时

改前   原件 ──克隆──→ A        改后   原件 ──克隆──→ A
         ├──克隆──→ B                  └──移动──→ B
         └──释放
```

新版在循环前保存候选数量。取得空位后，下面的逻辑在构造信封的闭包里执行。

```rust
let body = body.clone();
let headers = if index + 1 == count {
    std::mem::take(&mut headers)
} else {
    headers.clone()
};
(body, headers)
```

`mem::take` 把原来的值移出来，用 `Headers::default()` 留下一个有效的空集合。这样循环变量仍然有效，原来的字符串也不需要再复制。

**正文仍然调用 `body.clone()`。** 正文的类型由用户提供，`Clone` 可能执行用户代码，甚至在克隆时注销订阅。因此要先预留邮箱空位，再克隆，真正提交时再次检查订阅能否接受消息。

## 用实测验证预测

同样广播 2,048 次，两个订阅者，三个标头。单独的分配采样进程记录到以下结果。

| 指标 | 改前 | 改后 |
|---|---:|---:|
| 可见分配次数 | 49,744 | 35,405 |
| 累计申请字节 | 1,963,933 | 1,655,608 |

每次少了 `(49744 − 35405) / 2048 ≈ 7` 次，和按数据结构计算的结果吻合。再用独立吞吐进程测一次无标头广播，349 → 353 万次/s，收益主要出现在需要深拷贝的输入上。

[广播基准](../../benches/messaging_load.rs) 先发完 16,384 次，再逐个邮箱确认正文和标头顺序。每个邮箱都能放下整轮消息，每轮都检查零丢弃。吞吐按广播调用次数计算，两个订阅者不会把分子乘二。

## 练习　如果最后一个邮箱满了呢

三个候选 A、B、C 中，A 和 B 有空位，C 已满。改后要克隆几份标头？

**答案**　两份。代码判断的是候选列表的最后一项。C 没拿到空位，跳过构造信封。B 执行时还不知道 C 能否接收，因此 B 也会克隆。若三个候选都成功，同样只克隆两份，C 直接接收原件。

```sh
cargo bench --locked --bench messaging_load -- broadcast
VERTX_BENCH_PROFILE=3 cargo bench --locked --bench messaging_load -- broadcast
cargo test --test integration broadcast_and_round_robin_use_the_same_subscribers
cargo test --test integration publish_rechecks_admission_after_reentrant_clone
```

[多值与克隆回归测试](../../tests/integration/eventbus/broadcast.rs) · [预留和提交的检查](../../src/eventbus/queue.rs) · [克隆深度与 Arc](../rust-arc-weak.md)
