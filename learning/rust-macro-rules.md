# 从加一到生成方法，读懂 Rust 的 `macro_rules!`

**读宏时，先看调用传了什么，再把参数代入模板，最后按普通 Rust 代码来读。** 编译器把宏调用换成生成的代码，这一步叫宏展开。

## 1. 从加一开始

`println!` 和 [`matches!`](rust-matches.md) 都是宏。名字后面的 `!` 表示调用宏。下面用 `macro_rules!` 自己定义一个声明式宏。

```rust
macro_rules! add_one {
    ($value:expr) => {
        $value + 1
    };
}

fn main() {
    let answer = add_one!(20 * 2);
    assert_eq!(answer, 41);
}
```

把调用和定义放在一起看。

```text
调用      add_one!(20 * 2)
匹配      $value 接收整个表达式 20 * 2
模板      $value + 1
展开后    (20 * 2) + 1
```

| 写法 | 含义 |
|---|---|
| `macro_rules! add_one` | 定义名为 `add_one` 的宏 |
| `($value:expr)` | 匹配一个表达式，给它起名 `$value` |
| `=>` | 左边写匹配规则，右边写生成的代码 |
| `$value` | 在模板里使用刚才匹配到的表达式 |

这里用宏加一只是为了看懂语法。实际写加法直接用 `+ 1` 就够了。

## 2. 传入一个类型，生成一整个 impl

假设两个结构体都要提供 `id()`，而且都有一个 `u32` 类型的 `id` 字段。

```rust
struct User { id: u32 }
struct Order { id: u32 }

macro_rules! impl_id {
    ($ty:ty) => {
        impl $ty {
            fn id(&self) -> u32 {
                self.id
            }
        }
    };
}

impl_id!(User);
impl_id!(Order);

fn main() {
    let user = User { id: 7 };
    let order = Order { id: 42 };
    assert_eq!(user.id(), 7);
    assert_eq!(order.id(), 42);
}
```

`$ty:ty` 里两个 `ty` 的含义不同。左边的 `$ty` 是自己起的名字，右边的 `ty` 表示要匹配 Rust 类型。也可以写成 `$target:ty`，模板里对应写 `impl $target`。

第一处调用 `impl_id!(User);` 展开后相当于手写下面的代码。

```rust
impl User {
    fn id(&self) -> u32 {
        self.id
    }
}
```

第二处调用生成 `impl Order`。如果 `Order` 没有 `id` 字段，生成的方法就无法通过编译。

## 3. 先看懂两对括号

项目里有一段 `($get)(self)`。先把宏放一边，看看普通[闭包](rust-closure-traits.md)怎么调用。

```rust
fn main() {
    let add_one = |x: i32| x + 1;
    let a = add_one(10);

    // 把上面的变量名换成闭包本身。
    let b = (|x: i32| x + 1)(10);
    assert_eq!(a, b);
}
```

```text
(|x: i32| x + 1) (10)
 └─── 闭包 ─────┘  └─ 调用时传入的参数
```

同理，`($get)(self)` 的第一对括号把传入的表达式括起来，第二对括号调用它，传入当前对象的引用 `self`。

## 4. 回到项目里的 blocking_methods!

[完整实现](../src/context/blocking.rs)给四种类型各生成两个方法。先只看较短的一个。

```rust
macro_rules! blocking_methods {
    ($ty:ty, $get:expr) => {
        impl $ty {
            pub fn blocking_executor(&self, name: &str) -> Result<BlockingExecutor> {
                ($get)(self)?.blocking_executor(name)
            }
        }
    };
}
```

先读最短的调用。

```rust
blocking_methods!(ContextHandle, ContextHandle::resolve);
```

| 参数 | 传入的内容 | 用途 |
|---|---|---|
| `$ty:ty` | `ContextHandle` | 给哪个类型生成方法 |
| `$get:expr` | `ContextHandle::resolve` | 如何取得内部的 `Context` |

注意 `resolve` 后面没有 `()`。这里传入方法本身，等业务调用生成的 `blocking_executor` 时，才会执行 `resolve`。

```rust
impl ContextHandle {
    pub fn blocking_executor(&self, name: &str) -> Result<BlockingExecutor> {
        (ContextHandle::resolve)(self)?.blocking_executor(name)
    }
}
```

方法体拆开写就很熟悉了。

```rust
let ctx = self.resolve()?;
ctx.blocking_executor(name)
```

`?` 在成功时取出内部的 `Context`，失败时让当前方法提前返回错误。两个方法虽然同名，外层的接收者是 `ContextHandle`，内层是 `Context`，所以不会递归调用自己。

## 5. 换成 EventLoopContext，为什么要传闭包？

这里需要先检查当前执行环境，再取出内部的 Context。闭包可以把这两步一起传给宏。

```rust
blocking_methods!(
    crate::EventLoopContext,
    |c: &crate::EventLoopContext| -> Result<Context> {
        c.ctx.check_current()?;
        Ok(c.ctx.clone())
    }
);
```

这次 `$ty` 是 `crate::EventLoopContext`，`$get` 是整个闭包。代入 `($get)(self)?` 后，得到下面的写法。

```rust
let ctx = (|c: &crate::EventLoopContext| -> Result<Context> {
    c.ctx.check_current()?;
    Ok(c.ctx.clone())
})(self)?;
```

调用时，闭包参数 `c` 接收的就是外层方法的 `self`。第一个 `?` 让闭包在检查失败时返回错误，第二个 `?` 把错误从外层方法返回给调用方。

把闭包里的步骤直接写进方法，两个生成的方法就可以这样理解。

```rust
impl EventLoopContext {
    pub fn spawn_blocking<F, T>(&self, f: F) -> Result<TaskHandle<T>>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.ctx.check_current()?;
        let ctx = self.ctx.clone();
        ctx.submit_blocking(f, PoolId::DEFAULT)
    }

    pub fn blocking_executor(&self, name: &str) -> Result<BlockingExecutor> {
        self.ctx.check_current()?;
        let ctx = self.ctx.clone();
        ctx.blocking_executor(name)
    }
}
```

这里有两个容易混淆的调用。

| 传入什么 | 什么时候执行 | 做什么 |
|---|---|---|
| 宏参数 `$get` | 调用生成的方法时，在当前调用方执行 | 获取内部 Context |
| 业务参数 `f` | 任务被接受并轮到它执行时，在阻塞池线程执行 | 运行用户提交的工作 |

**编译时生成方法，运行时才获取 Context 和提交任务。** 四种类型共用同一份方法模板，只替换获取 Context 的步骤。

| 类型 | 获取内部 Context 的方式 |
|---|---|
| `EventLoopContext`、`WorkerContext` | 先检查当前执行环境，再克隆内部 Context |
| `ContextHandle` | 调用 `resolve()`，检查能否取得原来的 Context |
| `StopContext` | 克隆包装的 Context，保留停止回调的清理权限 |
