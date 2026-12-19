# Rust 单元结构体的类型名和值

`struct Transformer;` 声明了一个没有字段的结构体，叫作**单元结构体**。这条声明让 `Transformer` 同时出现在类型命名空间和值命名空间。代码写在什么位置，Rust 就到对应的命名空间查找这个名字。

```rust
struct Transformer;

fn main() {
    let instance: Transformer = Transformer;
    //            ^ 类型         ^ 这个类型的值
    let _: Transformer = instance;
}
```

| 声明 | 类型写法 | 构造值的写法 |
|---|---|---|
| `struct Transformer;` | `Transformer` | `Transformer` |
| `struct Port(u16);` | `Port` | `Port(8080)` |
| `struct Options { port: u16 }` | `Options` | `Options { port: 8080 }` |
| `struct Empty {}` | `Empty` | `Empty {}` |

`struct Empty {}` 也没有字段。上表的构造写法取决于声明用的是分号、圆括号还是花括号。

## 放进部署闭包

```rust
struct Transformer;

fn main() {
    let create_transformer = || Transformer;
    let instance: Transformer = create_transformer();
    let _: Transformer = instance;
}
```

`|| Transformer` 是一个无参数闭包。闭包体中的 `Transformer` 出现在表达式位置，所以每次调用都会返回一个 `Transformer` 值。`vertx.deploy(Transformer)` 直接传入这个值。需要在目标 EventLoop 构造时，可以用 `vertx.deployment_builder().deploy_with_factory(|| Transformer)`，框架会先调用闭包，再执行实例的 `start`。

用 Java 对照，工厂闭包对应 `() -> new Transformer()`。
