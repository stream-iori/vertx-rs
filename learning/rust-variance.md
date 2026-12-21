# Rust 泛型的协变、逆变和不变

型变（variance）描述**类型参数能替换时，外层类型能否跟着替换**。在这个项目里，`MessageAddress<'a, T>` 用 `PhantomData<fn(T) -> T>` 把消息类型固定为 `T`，同时允许地址名的借用生命周期缩短。

## 三种型变

用 `A → B` 表示 `A` 是 `B` 的子类型，可以在需要 `B` 的地方使用 `A`。例如 `&'static str` 可以用作 `&'short str`，因为它在那段较短的时间内始终有效。 [Rust Reference 的子类型规则](https://doc.rust-lang.org/reference/subtyping.html)

| `F<T>` 对 `T` 的型变 | 已知 `A → B` 时 | Rust 例子 |
|---|---|---|
| 协变（covariant） | `F<A> → F<B>`，沿原方向 | `&T`、`fn() -> T`、`PhantomData<T>` |
| 逆变（contravariant） | `F<B> → F<A>`，方向反过来 | `fn(T)` |
| 不变（invariant） | `F<A>` 和 `F<B>` 需要各自的类型 | `&mut T`、`fn(T) -> T` |

表里讨论的是 `T`。比如 `&'a mut T` 对被引用的 `T` 不变，对引用自己的生命周期 `'a` 仍然协变。 [Rust Reference 的型变规则](https://doc.rust-lang.org/reference/subtyping.html#variance)

## 为什么函数参数逆变，返回值协变

设 `A → B`。某段代码期待拿到一个函数 `fn(B) -> B`，试着把 `fn(A) -> A` 交给它。

```text
调用方传入 B ── 需要 B → A ──→ 原函数接收 A
调用方拿到 B ←── 需要 A → B ── 原函数返回 A
```

| 位置 | 要求 |
|---|---|
| 参数 | 调用方有权传入任意 `B`，实际函数必须都能接收，所以需要 `B → A`。 |
| 返回值 | 实际函数返回 `A`，调用方按 `B` 使用，所以需要 `A → B`。 |

同一个 `T` 在 `fn(T) -> T` 里占了两个位置。假如两个类型之间只能单向替换，函数签名就无法满足两边的要求，因此这里的 `T` 不变。 [Rust Reference 的函数指针型变](https://doc.rust-lang.org/reference/subtyping.html#variance)

## 为什么地址用 PhantomData<fn(T) -> T>

地址值只保存地址名。`PhantomData` 是零大小的字段，编译器通过它把消息类型纳入地址的类型检查。具体用哪种标记决定 `T` 的型变。 [Rustonomicon 的 PhantomData 对照表](https://doc.rust-lang.org/nomicon/phantom-data.html#table-of-phantomdata-patterns)

下面用两个函数指针作为消息类型。能接收任意生命周期引用的函数，当然也能接收 `&'static str`，所以 `AnyRef → StaticRef`。这两个函数指针类型本身都满足 `'static`。 [Rust 标准库 TypeId 的型变说明](https://doc.rust-lang.org/std/any/struct.TypeId.html#danger-of-improper-variance)

```rust
use std::marker::PhantomData;

type AnyRef = fn(&str);
type StaticRef = fn(&'static str);

struct Covariant<T>(PhantomData<T>);

fn main() {
    let address: Covariant<AnyRef> = Covariant(PhantomData);
    let _: Covariant<StaticRef> = address; // 编译通过
}
```

下面直接放入 `MessageAddress` 的结构体和构造函数。做同一件事时，最后一行会报类型不匹配。

```rust,compile_fail,E0308
use std::marker::PhantomData;

pub struct MessageAddress<'a, T> {
    address: &'a str,
    message_type: PhantomData<fn(T) -> T>,
}

impl<'a, T: Send + 'static> MessageAddress<'a, T> {
    pub const fn new(address: &'a str) -> Self {
        Self {
            address,
            message_type: PhantomData,
        }
    }
}

type AnyRef = fn(&str);
type StaticRef = fn(&'static str);

fn main() {
    let address: MessageAddress<'static, AnyRef> = MessageAddress::new("demo");
    let _: MessageAddress<'static, StaticRef> = address; // E0308
}
```

发送和订阅 API 用地址声明的 `T` 检查消息体。运行时，路由还会用 `TypeId::of::<T>()` 比对独立声明的同名地址。`PhantomData<fn(T) -> T>` 保证已有地址的消息类型在编译期保持固定。

同一个标记也能用来限制跨线程访问，见[用 PhantomData 和 Rc 把结构体标记为 !Send + !Sync](rust-phantom-data.md)。
