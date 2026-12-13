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
use vertx_rs::{EventBus, RequestAddress, Result};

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

当请求需要等队列空位或消费者回复时，Future 会暂停，EventLoop 可以继续运行其他任务。若函数体里调用 `std::thread::sleep`，睡眠期间仍会占住执行它的线程。
