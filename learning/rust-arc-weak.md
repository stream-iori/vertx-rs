# 用 Weak 打破 Arc 强引用环

两个对象需要互相访问时，可以让拥有方用 `Arc` 持有另一方，另一方用 `Weak` 回指。这样既能找到拥有方，也允许它在最后一份强引用释放后执行 `Drop`。

| 类型或方法 | 行为 |
|---|---|
| `Arc<T>` | 共享所有权。最后一份强引用被释放时，`T` 会被析构。 |
| `Arc::downgrade(&arc)` | 创建一个 `Weak<T>`，强引用计数保持不变。 |
| `weak.upgrade()` | 对象还活着时返回 `Some(Arc<T>)`，对象已析构时返回 `None`。 |

如果两个对象互相持有 `Arc`，即使外部句柄全部释放，两个对象仍会各自持有对方的一份强引用，引用计数都到不了零。把回指改为 `Weak`，就能打破这个强引用环。

## vertx-rs 的例子

```text
应用侧 Vertx ── Arc ──→ InstanceOwner ── Arc ──→ VertxInner
所有 Vertx ───────────────────────────── Arc ──→ VertxInner
Context ── Arc ─→ ContextData ────────── Weak ──→ VertxInner
Deployment ─────────── Weak ──→ ContextData
```

- `VertxInner` 和 `ContextData` 通过 `Arc` 共用执行器、实例服务和实例生命周期状态。
- 创建 `ContextData` 时，用 `Arc::downgrade()` 保存对 `VertxInner` 的弱引用。
- Verticle 和 `run_on_context` 收到的 `Vertx` 共享 `VertxInner`。应用侧句柄额外共享一个 `Arc<InstanceOwner>`，最后一份强引用释放时发起后台关闭。

[内部 Context](../src/context.rs) · [实例句柄和所有权](../src/vertx.rs) · [实例业务方法](../src/vertx/services.rs)

## Clone 的复制深度

Rust 的 `Clone` 没有统一的深浅规则。类型自己决定怎样克隆。`#[derive(Clone)]` 会对结构体的每个字段调用该字段的 `clone()`，再用结果构造一个新值。

| 字段类型 | 克隆结果 |
|---|---|
| `bool` | 按值复制 |
| `String` | 复制字符串内容，新旧字符串可以各自修改 |
| 同样派生了 `Clone` 的内层结构体 | 继续逐字段调用内层字段的 `clone()` |
| `Arc<T>` | 新建一个共享句柄，强引用计数加一，两个句柄指向同一个 `T` |
| `Weak<T>` | 新建一个弱句柄，弱引用计数加一，强引用计数保持不变 |
| `Vec<Arc<T>>` | 新建一个向量，各元素克隆 `Arc` 句柄，底层的 `T` 仍共享 |

例如内部的 `Context::for_stop()` 先克隆一个 `Context`，再把副本的 `stopping` 设为 true。两个值各有一份 `stopping: bool`，通过各自的 `Arc` 共享同一份 `ContextData`。

```text
ctx.data           ──┐
                     ├──→ ContextData ──→ ExceptionSlot(RwLock<State>)
stop_ctx.data      ──┘
```

`ContextData`、`ExceptionSlot` 和 `RwLock` 都无需实现 `Clone`，因为 `Arc<T>` 的 `Clone` 实现无需克隆 `T`。通过其中一个 `Context` 设置异常回调，另一个也会读到同一个槽位。可以把这次 `Context::clone()` 称为浅克隆，判断依据是 `data` 字段的具体类型。

`pipeline` 的 Hasher 在 `start` 里克隆框架传入的 `Vertx`，把克隆移入 `handler`。处理器在 Hasher 部署的 Context 中调用 `execute_blocking`，该 Context 决定有序任务的排队来源。

[Hasher 消费任务](../examples/pipeline.rs) · [Context 定义](../src/context.rs) · [ExceptionSlot 定义](../src/context/exception_handler.rs)

## Vertx 的 #[derive(Clone)]

`#[derive(Clone)]` 让编译器为 `Vertx` 生成 `Clone` 实现，逐字段克隆 `_owner` 和 `inner`。生成的行为等价于下面的手写实现。 [Vertx 定义](../src/vertx.rs)

```rust
impl Clone for Vertx {
    fn clone(&self) -> Self {
        Self {
            _owner: self._owner.clone(),
            inner: Arc::clone(&self.inner),
        }
    }
}
```

`Arc::clone(&self.inner)` 增加强引用计数，返回一个指向同一份 `VertxInner` 的 `Arc`。两个句柄共用线程池、EventBus 和部署表，也观察同一次关闭。框架传入的句柄的 `_owner` 为 `None`，克隆后仍为 `None`。

`VertxInner` 本身无需实现 `Clone`。`Arc<VertxInner>` 这个字段类型决定了共享所有权，`#[derive(Clone)]` 则让外层 `Vertx` 句柄也能调用 `.clone()`。

## 用前导下划线标记只需持有的值

私有字段只需要持有时，可以在有意义的名字前加 `_`。例如 `_owner` 可以压掉字段未读取的 `dead_code` 警告，字段照常参与 `#[derive(Clone)]`，也照常析构。局部变量 `_guard` 用的是同样的命名惯例，对应 `unused_variables` 警告。 [dead_code](https://doc.rust-lang.org/stable/rustc/lints/listing/warn-by-default.html#dead-code) · [unused_variables](https://doc.rust-lang.org/stable/rustc/lints/listing/warn-by-default.html#unused-variables)

| 写法 | 为什么要持有 |
|---|---|
| `let _guard = mutex.lock().unwrap();` | 让锁在这段作用域内保持锁定，`_guard` 析构时解锁。 [标准库示例](https://doc.rust-lang.org/src/std/sync/poison/mutex.rs.html#145) |
| `_owner: Option<Arc<InstanceOwner>>` | 应用侧句柄共享 `InstanceOwner`。最后一个持有它的句柄释放时，`InstanceOwner::drop` 发起后台关闭。 [Vertx 实现](../src/vertx.rs) |
