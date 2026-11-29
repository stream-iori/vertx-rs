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
