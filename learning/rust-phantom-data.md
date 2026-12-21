# 用 PhantomData<Rc<()>> 把结构体标记为 !Send + !Sync

**想让一个结构体只能在本线程使用，可以加一个私有字段 `local: PhantomData<Rc<()>>`。** 编译器会在编译时检查这个限制。

## 从一个只有编号的结构体开始

```rust
struct LocalHandle {
    id: u64,
}
```

虽然名字里有 `Local`，但唯一的字段 `u64` 同时实现了 `Send` 和 `Sync`，所以编译器也会自动为 `LocalHandle` 实现这两个 trait。

假设这个编号只能在创建它的线程上使用，怎么让编译器知道？

```rust
use std::marker::PhantomData;
use std::rc::Rc;

struct LocalHandle {
    id: u64,
    local: PhantomData<Rc<()>>,
}

fn main() {
    let handle = LocalHandle {
        id: 42,
        local: PhantomData,
    };

    assert_eq!(handle.id, 42);
    assert_eq!(std::mem::size_of_val(&handle.local), 0);
}
```

## 为什么选 Rc？

Rust 根据字段类型自动判断结构体是否实现 `Send` 和 `Sync`。对于这两个 trait，编译器会把 `PhantomData<T>` 当作结构体持有一个 `T` 来检查。

```text
Rc<()>                     !Send + !Sync
  ↓ 放进 PhantomData
PhantomData<Rc<()>>        !Send + !Sync
  ↓ 作为字段
LocalHandle                !Send + !Sync
```

| 写法 | 作用 |
|---|---|
| `Rc` | 引用计数使用非原子操作，既不能跨线程移动，也不能跨线程共享引用 |
| `()` | 这里只需要借用 `Rc` 的类型特性，里面放什么数据无关紧要 |
| `PhantomData` | 让类型参与编译检查，字段本身占 0 字节 |

初始化时只写 `local: PhantomData`。编译器从字段声明推断出类型。整个过程没有调用 `Rc::new()`，不会分配堆内存，也没有引用计数操作。

## 怎么验证两个限制？

把下面的代码加到上面的示例末尾。分别取消两行调用的注释，编译器都会报错。

```rust
fn require_send<T: Send>() {}
fn require_sync<T: Sync>() {}

fn check() {
    // require_send::<LocalHandle>();
    // require_sync::<LocalHandle>();
}
```

| 编译检查 | 限制 |
|---|---|
| `!Send` | 不能把整个 `LocalHandle` 的所有权转移到另一个线程 |
| `!Sync` | 不能把共享引用 `&LocalHandle` 传给另一个线程 |

在同一线程内仍然可以移动和借用这个对象。单独复制出来的 `handle.id` 仍然是 `u64`，可以跨线程传递。

## 项目里为什么给 EventLoopContext 加这个字段？

见 [EventLoopContext 的定义](../src/context/public.rs#L17)。

```rust
pub struct EventLoopContext {
    pub(crate) ctx: Context,
    vertx: Vertx,
    local: PhantomData<Rc<()>>,
}
```

EventLoop 的调度器负责让本地任务在固定的 OS 线程上运行。`local` 字段负责让编译器阻止业务代码把这个 Context 或它的共享引用带到其他线程。

需要从其他线程向原 Context 提交任务时，先用 `ctx.handle()` 获取可跨线程传递的 `ContextHandle`。见[跨线程回派示例](../examples/context_handle.rs)。
