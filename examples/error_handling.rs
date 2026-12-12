//! Context 内同步计数，普通任务的业务错误交给等待者。
//! cargo run --example error_handling
mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use vertx_rs::{Result, VertxError, VertxRuntime, eventbus::RequestAddress};

const INPUT: RequestAddress<u8, u8> = RequestAddress::new("readings");

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let mut runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .exception_handler(|error| tracing::error!(%error, "instance failure"))
        .build()?;

    support::run_and_close(&mut runtime, async |vx| {
        let failures = Arc::new(AtomicUsize::new(0));
        let count = failures.clone();
        vx.deploy_fn(async move |ctx| {
            // 在出错的线程上执行，只做轻量操作。
            ctx.set_exception_handler(move |_| {
                count.fetch_add(1, Ordering::Relaxed);
            })?;
            ctx.request_consumer(&INPUT)?.handler(|request| {
                let value = *request.body();
                if value == 0 {
                    return Err(VertxError::Other("invalid reading".into()));
                }
                request.reply(value)
            })?;

            let output = ctx
                .spawn(async { Err::<(), _>("missing reading") })?
                .await?;
            assert_eq!(output, Err("missing reading"));
            Ok(())
        })
        .await?;

        let bus = vx.event_bus();
        assert!(matches!(
            bus.request(&INPUT, 0).await,
            Err(VertxError::ReplyClosed)
        ));
        assert_eq!(bus.request(&INPUT, 42).await?, 42);
        assert_eq!(failures.load(Ordering::Relaxed), 1);
        println!("Context 记录了 1 次处理失败，下一条请求成功");
        Ok(())
    })
    .await
}
