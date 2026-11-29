# 把 Arc 放在真正需要共享的那一层

每个使用方有自己的身份、归属或配置时，用一个小结构体保存这些差异，在里面用 `Arc` 共享公共资源。例如每个商户句柄各自持有 `MerchantId`，通过 `Arc<GatewayClient>` 共用网关客户端及其连接池。

```rust
use std::sync::Arc;

type MerchantId = &'static str;

struct GatewayClient {
    endpoint: &'static str,
}

struct PaymentClient {
    merchant_id: MerchantId,
    gateway: Arc<GatewayClient>,
}

fn main() {
    let gateway = Arc::new(GatewayClient {
        endpoint: "payments.example",
    });
    let shop_a = PaymentClient {
        merchant_id: "A",
        gateway: Arc::clone(&gateway),
    };
    let shop_b = PaymentClient {
        merchant_id: "B",
        gateway,
    };

    assert_ne!(shop_a.merchant_id, shop_b.merchant_id);
    assert!(Arc::ptr_eq(&shop_a.gateway, &shop_b.gateway));
    drop(shop_a);
    assert_eq!(shop_b.gateway.endpoint, "payments.example");
}
```

这个例子假设商户身份和鉴权信息按请求传入。如果客户端在创建时已经绑定了商户凭据，共享范围就应限于使用同一套凭据的调用方。支付单号、金额这类每次都不同的数据，由调用方作为方法参数传入。

同一家商户的多个任务需要共享整个客户端时，可以用 `Arc<PaymentClient>`。
