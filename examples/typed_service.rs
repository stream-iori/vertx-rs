//! 用两层 Result 区分请求失败和业务拒绝。
//! cargo run --example typed_service

use vertx_rs::{
    Result, VertxRuntime,
    eventbus::{ConsumerOptions, RequestAddress},
};

#[derive(Debug, PartialEq)]
struct Overflow;

type Answer = std::result::Result<u32, Overflow>;
const DOUBLE: RequestAddress<u32, Answer> = RequestAddress::new("double");

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::try_new()?;
    runtime
        .run(async |vertx| {
            vertx
                .deploy_with_start(async |ctx| {
                    // 无状态计算可以显式提高并发上限，默认是 1。
                    let options = ConsumerOptions::new().with_max_concurrency(4);
                    ctx.event_bus()
                        .respond_with_options(&DOUBLE, options, |n| async move {
                            n.checked_mul(2).ok_or(Overflow)
                        })?;
                    Ok(())
                })
                .await?;

            let bus = vertx.event_bus();
            // ? 传播路由、超时等请求错误，两个业务结果仍交给调用方。
            let (normal, overflow) =
                tokio::try_join!(bus.request(&DOUBLE, 21), bus.request(&DOUBLE, u32::MAX))?;
            assert_eq!(normal, Ok(42));
            assert_eq!(overflow, Err(Overflow));
            println!("21 -> {normal:?}, u32::MAX -> {overflow:?}");
            Ok(())
        })
        .await
}
