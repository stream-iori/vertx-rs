# Rust 泛型中的关联类型约束

超市要把需要冷藏的商品送进冷链队列。`T: DeliveryOrder<Cargo: NeedsCooling>` 可以从外往里读两层：`T` 得是一种配送订单，它的货物类型还得满足 `NeedsCooling`。

| 语法 | 要求 |
|---|---|
| `T: DeliveryOrder` | `T` 实现配送订单 trait。每种订单在实现这个 trait 时，都用 `type Cargo = ...` 指定自己的货物类型。`Cargo` 就是关联类型。 |
| `Cargo: NeedsCooling` | 货物类型实现 `NeedsCooling`。鲜奶、冰淇淋都能满足这个要求。 |
| `Cargo = Milk` | 货物类型必须是鲜奶。任何货物类型为 `Milk` 的配送订单都满足这个要求。 |

## 同一个约束的两种写法

可以把约束写到泛型参数里，也可以在 `where` 里拆成两条。`<T as DeliveryOrder>::Cargo` 读作「`T` 实现 `DeliveryOrder` 时指定的 `Cargo` 类型」。两种写法接受同样的订单，编译器在调用时检查这些约束。

```rust
trait NeedsCooling {}

struct Milk;
struct IceCream;
struct Tissues;

impl NeedsCooling for Milk {}
impl NeedsCooling for IceCream {}

trait DeliveryOrder {
    type Cargo;
}

struct MilkOrder;
struct IceCreamOrder;
struct TissueOrder;

impl DeliveryOrder for MilkOrder {
    type Cargo = Milk;
}

impl DeliveryOrder for IceCreamOrder {
    type Cargo = IceCream;
}

impl DeliveryOrder for TissueOrder {
    type Cargo = Tissues;
}

fn cold_queue<T: DeliveryOrder<Cargo: NeedsCooling>>(_order: T) -> &'static str {
    "冷藏队列"
}

fn cold_queue_where<T>(_order: T) -> &'static str
where
    T: DeliveryOrder,
    <T as DeliveryOrder>::Cargo: NeedsCooling,
{
    "冷藏队列"
}

fn milk_queue<T: DeliveryOrder<Cargo = Milk>>(_order: T) -> &'static str {
    "鲜奶队列"
}

fn main() {
    assert_eq!(cold_queue(MilkOrder), cold_queue_where(MilkOrder));
    assert_eq!(cold_queue(IceCreamOrder), cold_queue_where(IceCreamOrder));
    assert_eq!(milk_queue(MilkOrder), "鲜奶队列");

    // cold_queue(TissueOrder);  // Tissues 没有实现 NeedsCooling
    // milk_queue(IceCreamOrder); // Cargo 是 IceCream，要求是 Milk
}
```
