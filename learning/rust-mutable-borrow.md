# Rust 的 `&mut` 与 `mem::take`

`&mut batch` 会借用 `batch` 的存储位置，得到一个可变引用。这个引用可以保存到变量里，也可以直接传给函数。借用期间，可以通过引用修改 `batch`。

| 写法 | 怎么读 |
|---|---|
| `let mut batch = vec![1, 2];` | `mut` 修饰变量绑定，允许修改或可变借用 `batch` |
| `let r = &mut batch;` | `&mut batch` 是借用表达式，结果是一个可变引用 |
| `let r: &mut Vec<i32> = &mut batch;` | 冒号后的 `&mut Vec<i32>` 是类型，等号后的 `&mut batch` 是借用表达式 |
| `*r = vec![3];` | `*r` 指向原来的存储位置，可以在赋值左边替换其中的值 |

## 为什么等号右边能写 `&mut`

`let r = &mut batch;` 的右边是初始化表达式，Rust 会求值并把得到的引用绑定给 `r`。这里有两层：`batch` 是有存储位置的表达式，整个 `&mut batch` 则产生一个引用值。因此借用表达式也可以直接出现在函数参数里，例如 `std::mem::take(&mut batch)`。

普通赋值的左边需要一个可写的位置。`*r` 指向这样的地方，所以可以写 `*r = vec![3]`。`&mut batch` 产生的是引用值，`&mut batch = vec![3]` 会编译失败。

## 回调中为什么用 `mem::take`

[pipeline 的 Collector](../examples/pipeline.rs) 早先用 `.send(std::mem::take(&mut batch))` 发送攒满的一批结果。拆开看：

```rust
let full_batch = std::mem::take(&mut batch);
sender.send(full_batch);
```

`take` 的签名是 `fn take<T: Default>(dest: &mut T) -> T`。它通过可变引用在原位置放入 `T::default()`，然后把原值按所有权返回。对 `Vec` 来说，原位置留下空 `Vec`，旧 `Vec` 连同它持有的缓冲区一起交给 `send`，无需复制元素。

如果写 `send(batch)`，捕获的 `Vec` 会被直接移出闭包。这里的 handler 要满足 `FnMut`，只能通过可变借用访问捕获的状态，不能把其中的 `Vec` 直接移走，即使业务逻辑只发送一次。`mem::take` 在取出旧值时填入空 `Vec`，所以 handler 的状态仍然完整。参见 [Rust 闭包的 Fn、FnMut 和 FnOnce](rust-closure-traits.md)。

现在 [pipeline 的 `collect`](../examples/pipeline.rs) 这个异步块持有 `Vec`，与发送方通过 `try_join!` 一起运行。收齐后直接返回整个容器，之后无需再访问这个变量。
