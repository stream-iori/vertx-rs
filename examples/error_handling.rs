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
        .exception_handler(|event| tracing::error!(kind = event.error.kind(), "instance failure"))
        .build()?;

    support::run_and_close(&mut runtime, async |vertx| {
        let failures = Arc::new(AtomicUsize::new(0));
        let count = failures.clone();
        let event_bus = vertx.event_bus();
        vertx
            .deployer()
            .start(async move |ctx| {
                // 在出错的线程上执行，只做轻量操作。
                ctx.set_exception_handler(move |_| {
                    count.fetch_add(1, Ordering::Relaxed);
                })?;
                event_bus.on_request(&INPUT, |request| {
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

        assert_eq!(failures.load(Ordering::Relaxed), 0);
        let event_bus = vertx.event_bus();
        assert!(matches!(
            event_bus.request(&INPUT, 0).await,
            Err(VertxError::ReplyClosed)
        ));
        assert_eq!(event_bus.request(&INPUT, 42).await?, 42);
        assert_eq!(failures.load(Ordering::Relaxed), 1);
        println!("普通任务的 Err 由等待者接收");
        println!("处理器失败触发 1 次 Context 回调，下一条请求返回 42");
        Ok(())
    })
    .await
}
