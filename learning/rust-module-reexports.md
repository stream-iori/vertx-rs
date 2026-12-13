# Rust 模块可见性与重导出

`pub use` 在当前模块增加一个公开路径，`pub(crate) use` 增加一个只对当前 crate 可见的路径。重导出的名字与原路径指向同一个类型。

```rust
mod storage {
    mod record {
        pub struct Item;
        pub(crate) struct Pending;
    }

    pub use record::Item;
    pub(crate) use record::Pending;
}

pub use storage::Item;

fn main() {
    let _: Item = storage::Item;
    let _ = storage::Pending;
}
```

```text
record::Item → storage::Item → crate::Item
```

如果这段代码放在一个叫 `catalog` 的库里，外部 crate 通过 `catalog::Item` 使用 `Item`。`storage` 是私有模块，`catalog::storage::Item` 无法从外部访问。`storage::Pending` 可在当前 crate 内使用。

`crate` 指当前正在编译的 crate。集成测试各自是独立 crate，只能使用库的公开 API。库源码内部的 `#[cfg(test)]` 模块仍属于该库，可以访问 `pub(crate)` 项。

项目里的 `ContextHandle` 也走这条路径。它定义在 [context/public.rs](../src/context/public.rs)，经 [context.rs](../src/context.rs) 和 [lib.rs](../src/lib.rs) 重导出。业务代码直接写 `use vertx_rs::ContextHandle;`，见[有序 blocking 示例](../examples/ordered_blocking.rs)。

## 内联子模块与 Java 内部类

[报价示例](../adapters/codec/examples/eventbus_codec.rs#L30)用 `mod wire { ... }` 把字节协议和编解码实现放在同一个命名空间。模块就写在当前文件里，因此叫内联模块。

| 示例里的写法 | 含义 |
|---|---|
| `mod wire { ... }` | 声明子模块，`wire` 本身没有实例 |
| `use super::{LineItem, Quote, QuoteRequest}` | 从父模块引入业务类型。这里的 `super` 指模块层级，和 Java 用 `super` 访问父类属于不同概念 |
| `pub(super) struct RequestCodec;` | 把 codec 的可见范围设为父模块及其子模块。这里的父模块是这个示例的 crate 根 |
| `const VERSION` | 保持默认私有，定义在 `wire`，供模块内部使用 |
| `ByteRequestAdapter::with_codecs(..., wire::RequestCodec, wire::ReplyCodec)` | 通过模块路径找到并传入 `RequestCodec` 的值。它是[单元结构体](rust-unit-struct.md) |

| 写法 | 承担什么职责 | 是否依附外部类实例 |
|---|---|---|
| Rust `mod wire` | 给类型、函数和常量分组，控制可见性 | 模块没有实例 |
| Java `private static class RequestCodec` | 把辅助类型放进外部类，供类内部使用 | 创建 codec 时无需外部类实例 |
| Java `private class RequestCodec` | 在外部类中声明非静态成员内部类 | 实例与一个外部类实例关联，可经 `Outer.this` 访问 |

这里最接近 Java 把辅助类型写成 `private static` 嵌套类的用法。Rust 由 `wire` 负责分组，由 `RequestCodec` 和 `ReplyCodec` 实现 `Codec<T>`。如果 codec 需要配置，可以给结构体加字段，由调用方显式传入。
