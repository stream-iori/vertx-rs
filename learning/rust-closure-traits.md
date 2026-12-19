# Rust 闭包的 Fn、FnMut 和 FnOnce

给函数参数选择闭包 trait 时，先看调用方需要什么能力。只调用一次就用 `FnOnce`，需要反复调用并允许修改捕获变量就用 `FnMut`，需要通过共享引用反复调用就用 `Fn`。

| Trait | 调用时如何使用闭包 | 典型行为 |
|---|---|---|
| `Fn` | 共享借用 `&self` | 每次读取捕获的配置。也可以通过 `Cell`、原子类型等修改内部状态。 |
| `FnMut` | 可变借用 `&mut self` | 每次修改闭包捕获的计数器。 |
| `FnOnce` | 取得所有权 `self` | 把捕获的值移出去，或把它交给另一个闭包。 |

`Fn` 也满足 `FnMut`，`FnMut` 也满足 `FnOnce`。所以参数写 `F: FnOnce(...)` 时，普通函数和可重复调用的闭包也能传入。

`move` 决定创建闭包时如何捕获变量。能否重复调用，要看执行闭包体时如何使用捕获值。

## 完整对比

```rust
fn main() {
    let name = String::from("Alice");
    let greet = move || println!("你好，{name}"); // Fn
    greet();
    greet();

    let mut count = 0;
    let mut next = move || {
        // FnMut
        count += 1;
        count
    };
    assert_eq!(next(), 1);
    assert_eq!(next(), 2);

    let token = String::from("ready");
    let take_token = move || token; // FnOnce
    assert_eq!(take_token(), "ready");
    // take_token(); // 编译错误，第一次调用已消费闭包
}
```

## 只调用一次的初始化函数

初始化函数只调用工厂一次，用 `FnOnce` 可以让工厂把捕获的资源交给返回值。

```rust
fn initialize<T>(factory: impl FnOnce() -> T) -> T {
    factory()
}

fn main() {
    let config = String::from("reports");
    let service_name = initialize(move || config);
    assert_eq!(service_name, "reports");
}
```

## 反复调用异步处理逻辑

`FnMut() -> Fut` 每次先调用闭包，再等待它返回的 Future。闭包保留计数器，每个 `async move` 块取得当次的计数值。跨线程提交任务时，执行器可以要求闭包和 Future 都满足 `Send`。在 Tokio 的 `LocalSet` 里用 `spawn_local` 可以持有 `Rc`。

下面的程序需要 Tokio 的 `macros` 和 `rt` 特性。

```rust
use std::{cell::Cell, future::Future, rc::Rc};
use tokio::task::{LocalSet, spawn_local};

async fn read_twice<Fut>(mut next: impl FnMut() -> Fut) -> [u32; 2]
where
    Fut: Future<Output = u32>,
{
    let first = next().await;
    [first, next().await]
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut count = 0;
    let result = read_twice(move || {
        count += 1;
        async move { count }
    })
    .await;
    assert_eq!(result, [1, 2]);

    let shared = Rc::new(Cell::new(0));
    let task_state = Rc::clone(&shared);
    LocalSet::new()
        .run_until(async move {
            spawn_local(async move {
                tokio::task::yield_now().await;
                task_state.set(1);
            })
            .await
            .unwrap();
        })
        .await;
    assert_eq!(shared.get(), 1);
}
```

也可以写 `async |value| { ... }` 创建异步闭包。用 `AsyncFn` 作为参数约束时，可以通过共享引用多次调用异步闭包，返回的 Future 可以借用闭包捕获的值。

想看闭包如何作为宏参数传入，见[从加一到生成方法，读懂 Rust 的 `macro_rules!`](rust-macro-rules.md)。
