# Rust 的 `async fn` 返回什么

调用 `async fn` 会得到一个 Future。签名里箭头后面的类型是 **Future 的 `Output`**，也就是 `.await` 完成后得到的值的类型。省略返回类型时，`Output` 是 `()`。

## 把 Future 显式写出来

下面两个函数的调用方式一样。编译器生成 Future 的具体类型，调用者可以通过 `Future<Output = u32>` 使用它。

```rust
use std::future::Future;

async fn answer() -> u32 {
    42
}

fn answer_explicit() -> impl Future<Output = u32> {
    async { 42 }
}
```

## 用 EventBus 请求来看

`EventBus::request` 写成 `async fn request(...) -> Result<Resp>`。这里用一个回复类型为 `String` 的地址，分开写调用、等待和取结果。

```rust
use vertx_rs::{Result, eventbus::{EventBus, RequestAddress}};

const LOOKUP: RequestAddress<u32, String> = RequestAddress::new("lookup");

async fn lookup(event_bus: &EventBus, body: u32) -> Result<String> {
    let request = event_bus.request(&LOOKUP, body);
    let result: Result<String> = request.await;
    let reply: String = result?;
    Ok(reply)
}
```

| 表达式 | 得到什么 |
|---|---|
| `event_bus.request(&LOOKUP, body)` | 创建 Future，此时还没发消息 |
| `request.await` | 推进请求并等待，完成时得到 `Result<String>` |
| `result?` | 成功时取出 `String`，失败时将错误向上传递 |

如果要验证请求是否超时，就保留 `.await` 得到的 `Result`，用 [`matches!` 判断错误类型](rust-matches.md)。直接写 `.await?` 会在超时时提前返回。

当请求需要等队列空位或消费者回复时，Future 会暂停，EventLoop 可以继续运行其他任务。若函数体里调用 `std::thread::sleep`，睡眠期间仍会占住执行它的线程。

## 为什么连续两次 `.await` 可能卡住

**`async fn` 和 `async {}` 创建的 Future 是惰性的。** 创建时，异步代码还没开始执行。第一次被轮询（`poll`）时才开始。同一段代码里连续写两个 `.await`，默认按顺序等待。

以[文件与控制指令示例](../examples/admission_limits.rs)为例，`producer` 和 `consumer` 都是直接用 `async {}` 创建的 Future。假如这样写，就会发生异步死锁。

```rust
producer.await?;
consumer.await?;
```

```text
生产者发送文件 1 → 容量为 1 的邮箱已满
生产者发送文件 2 → 等消费者取走文件 1
消费者开始执行   → 得等生产者先返回
```

等待空位时，当前任务可以让出线程，但执行位置仍停在第一个 `.await`。即使线程空闲，也没有其他任务负责取走文件 1。

示例用 `try_join!` 在同一个任务里并发推进两边。

```rust
tokio::try_join!(producer, consumer)?;
```

生产者等空位时，消费者可以取走文件 1。消费者等继续指令时，生产者可以送入文件 2，再发送指令。两边都成功后才继续，任一边返回错误时，`?` 会把错误传给调用方。

如果两个任务已经分别通过 `vertx.spawn(...)` 提交，它们就能独立运行。依次 `.await` 两个任务句柄，只决定先等哪个结果。
