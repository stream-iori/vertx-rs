# Rust 的 `matches!` 怎么用

**`matches!(值, 模式)` 判断一个值是否符合指定的模式，返回 `true` 或 `false`。**

在[请求超时示例](../examples/request_timeout.rs#L25)里，`reply.wait_closed().await` 等到调用方放弃接收回复。随后用这条断言验证迟到的回复会得到 `ReplyClosed`。

```rust
assert!(matches!(reply.send(answer), Err(VertxError::ReplyClosed)));
```

从里往外读，等价于下面三步。

```rust
let result = reply.send(answer);

let is_reply_closed = match result {
    Err(VertxError::ReplyClosed) => true,
    _ => false,
};

assert!(is_reply_closed);
```

`matches!` 负责判断，`assert!` 在判断结果为 `false` 时触发 panic。

## 为什么不用 `is_err()`

| 想验证什么 | 写法 |
|---|---|
| 操作失败了，原因不限 | `result.is_err()` |
| 回复失败，原因是对方已停止等待 | `matches!(result, Err(VertxError::ReplyClosed))` |
| 请求超时，具体时长不限 | `matches!(result, Err(VertxError::RequestTimeout(_)))` |

`_` 表示忽略这个位置的值。上面 `match` 里的 `_ => false` 匹配其余所有情况，`RequestTimeout(_)` 里的 `_` 只忽略超时时长。
