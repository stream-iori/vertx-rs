# Tokio watch 通道

`tokio::sync::watch` 保存一个**最新值**。一个或多个 `Sender<T>` 可以更新它，多个 `Receiver<T>` 可以分别观察变化。创建通道时必须提供初始值。

```text
watch::channel(初始值)
        ↓
Sender 更新最新值 ──→ Receiver A
                   └─→ Receiver B
```

写入 `A → B → C` 时，慢接收者可能跳过 `B`，直接读到 `C`。适合用它同步配置、运行状态和关闭结果。每项都需要处理的工作可以交给 `mpsc` 队列。

## Sender 的能力

| 方法 | 行为 |
|---|---|
| `send(value)` | 写入新值并通知接收者。没有接收者时返回错误，本次更新不会保存。 |
| `send_replace(value)` | 写入新值并返回旧值。没有接收者时也会保存新值。 |
| `send_modify(f)` | 原地修改当前值并通知接收者。 |
| `send_if_modified(f)` | 原地修改当前值。闭包返回 `true` 时通知接收者。 |
| `subscribe()` | 创建接收者。它可以立即读取当前值。 |
| `closed().await` | 等到所有接收者都被释放。之后仍可用 `subscribe()` 新建接收者。 |

## Receiver 怎么读

- `borrow()` 读取当前值，保留这次更新的未读状态。
- `borrow_and_update()` 读取当前值，并把它标记为已读。
- `changed().await` 等待未读更新。已有未读值时立即返回，并将其标记为已读。新订阅者把订阅时的当前值视为已读，需要主动读取初始状态。
- 在 `changed().await` 循环里，通常用 `borrow_and_update()` 读取最新值，以免两次操作之间又发生更新，导致下一轮重复处理同一个值。读完及时释放借用，尤其要在下一个 `.await` 前释放。

## 保存后台任务的最终结果

用 `Option<Result<(), E>>` 表达尚未完成、成功或失败。后台任务在清理结束后用 `send_replace` 保存结果，晚来的等待者也能拿到它。`wait_for` 先检查当前值，条件未满足才等待更新。

下面的程序需要 Tokio 的 `macros`、`rt` 和 `sync` 特性。

```rust
use tokio::sync::watch;

type ShutdownResult = Result<(), &'static str>;

async fn wait_closed(mut receiver: watch::Receiver<Option<ShutdownResult>>) -> ShutdownResult {
    let result = receiver
        .wait_for(Option::is_some)
        .await
        .map_err(|_| "关闭结果尚未发布，发送端已退出")?;
    (*result).expect("wait_for 已确认结果存在")
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let (result, receiver) = watch::channel(None);
    drop(receiver);

    // 后台任务清理完成，此时没有接收者。
    result.send_replace(Some(Ok(())));
    assert_eq!(wait_closed(result.subscribe()).await, Ok(()));
}
```
