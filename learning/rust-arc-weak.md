# Rust 的 Arc、Weak 与持有式资源管理

| 操作 | 行为 |
|---|---|
| `Arc::clone(&value)` | 共享同一个值，强引用计数加一。 |
| `Arc::downgrade(&value)` | 创建弱引用，强引用计数保持不变。 |
| `weak.upgrade()` | 值仍存活时取得 `Some(Arc<T>)`，否则得到 `None`。 |

## 用 Weak 回指拥有方

对象之间如果形成 `Arc` 强引用环，外部句柄全部释放后，环内对象仍然互相持有。把回指设为 `Weak`，最后一份强引用释放时，拥有方仍可析构。

```rust
use std::sync::{Arc, Weak};

struct Parent {
    child: Arc<Child>,
}

struct Child {
    parent: Weak<Parent>,
}

fn main() {
    let parent = Arc::new_cyclic(|parent| Parent {
        child: Arc::new(Child {
            parent: parent.clone(),
        }),
    });
    let child = Arc::clone(&parent.child);

    assert!(child.parent.upgrade().is_some());
    drop(parent);
    assert!(child.parent.upgrade().is_none());
}
```

## 克隆的深度由字段类型决定

`#[derive(Clone)]` 逐字段调用 `clone()`。`String` 克隆自己的内容，`Arc<T>` 只克隆共享句柄，`Arc<T>` 里的 `T` 无需实现 `Clone`。`Vec<Arc<T>>` 克隆出一个新向量，元素仍指向同一批值。

## 字段用来保持资源存活时

私有字段只靠持有和析构起作用时，可以用 `_owner` 这类说明用途的名字，压掉未读取字段的 `dead_code` 警告。它照常参与派生的 `Clone`，也照常析构。局部变量可用同样的命名方式，例如 `let _guard = mutex.lock().unwrap();` 让守卫持锁到作用域结束。

```rust
use std::sync::{Arc, mpsc};

struct Shutdown(mpsc::Sender<()>);

impl Drop for Shutdown {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

#[derive(Clone)]
struct ServiceHandle {
    _owner: Option<Arc<Shutdown>>,
    name: Arc<String>,
}

fn main() {
    let (stop, requested) = mpsc::channel();
    let owner = ServiceHandle {
        _owner: Some(Arc::new(Shutdown(stop))),
        name: Arc::new(String::from("reports")),
    };
    let another_owner = owner.clone();
    let observer = ServiceHandle {
        _owner: None,
        name: Arc::clone(&owner.name),
    };

    drop(owner);
    assert_eq!(requested.try_recv(), Err(mpsc::TryRecvError::Empty));
    drop(another_owner);
    requested.try_recv().unwrap();
    assert_eq!(observer.name.as_str(), "reports");
}
```

最后一个拥有者释放时，`Shutdown::drop` 发送停止信号。实际运行后台任务时，可以用 `join` 或完成信号确认清理已经结束。
