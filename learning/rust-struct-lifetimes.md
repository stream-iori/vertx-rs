# 结构体里的 `'a` 是什么意思

**结构体借用了外部数据，Rust 需要知道这些引用在哪段范围内有效。** 两个字段都写 `'a`，表示在这段范围内，两个引用都必须有效。它们指向的数据可以在不同时间创建，也可以在不同时间释放。

| 字段写法 | 谁拥有数据 |
|---|---|
| `name: String` | 结构体拥有字符串 |
| `name: &'a str` | 结构体借用字符串，原来的所有者继续持有它 |

即使只借用一个字段，也要在结构体定义里写明引用的生命周期。`'a` 只描述借用关系，不能让数据多活一会儿。

## 把同一行打印放在两个位置

先在花括号里面打印。这时 `name` 和 `address` 都还在。

```rust
struct User<'a> {
    name: &'a str,
    address: &'a str,
}

fn main() {
    let name = String::from("张三");
    let user;

    {
        let address = String::from("北京");
        user = User { name: &name, address: &address };
        println!("{}住在{}", user.name, user.address);
    } // address 在这里释放

    println!("{name}"); // name 仍然可用
}
```

```text
代码执行方向 →
name       ├─────────────────────────────────────┤
address          ├────────────────────────┤
两个字段的借用          ├────────────┤
                     创建 user    打印 user
```

`user` 声明在外层，最后一次使用却在内层。编译器允许这里的借用在打印后结束。

现在只把打印 `user` 的那一行移到花括号外面。

```compile_fail,E0597
struct User<'a> {
    name: &'a str,
    address: &'a str,
}

fn main() {
    let name = String::from("张三");
    let user;

    {
        let address = String::from("北京");
        user = User { name: &name, address: &address };
    } // address 已释放

    println!("{}住在{}", user.name, user.address);
    println!("{name}");
}
```

这次编译器报 `E0597`。虽然 `name` 还在，`address` 却活不到打印那一行。把 `address` 的声明移到外层，就能在外面打印了。

## 回到 vertx-rs 的 `ExceptionEvent<'a>`

[ExceptionEvent](../src/context/exception_handler.rs#L42) 中有两个借用字段。

| 字段 | 借用来源 |
|---|---|
| `deployment_name: Option<&'a str>` | 有部署名时，借用部署保存的名称 |
| `error: &'a VertxError` | 借用调用方传给 `report_error` 的错误 |

[report_error](../src/context/exception_handler.rs#L177) 创建临时事件，同步调用 `handler(&event)`。回调读取名称和错误时，两份数据都有效，框架也省去了复制它们的开销。

如果回调要把部署名发给后台任务，可以用 `event.deployment_name.map(str::to_owned)` 得到自己的 `Option<String>`。
