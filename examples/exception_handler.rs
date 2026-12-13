//! Context 异常回调优先，清除后由实例接手。故意触发两次 panic，预期正常退出。
//! cargo run --example exception_handler

use tokio::sync::mpsc;
use vertx_rs::{EventLoopContext, Result, VertxRuntime, task::JoinError};

async fn fail_once(ctx: &EventLoopContext) -> Result<()> {
    let task = ctx.spawn(async { panic!("演示受管任务失败") })?;
    assert!(matches!(task.await, Err(JoinError::Panic(_))));
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    // 回调在出错的线程同步执行。只做非阻塞通知，由应用打印结果。
    let (send, mut events) = mpsc::channel(2);
    let fallback = send.clone();
    let mut runtime = VertxRuntime::builder()
        .exception_handler(move |_| {
            let _ = fallback.try_send("实例");
        })
        .build()?;

    println!("接下来 Rust 的默认 panic hook 会打印两次 panicked");
    runtime
        .run(async move |vertx| {
            vertx
                .deployer()
                .start(async move |ctx| {
                    ctx.set_exception_handler(move |_| {
                        let _ = send.try_send("Context");
                    })?;
                    fail_once(ctx).await?;

                    ctx.clear_exception_handler()?;
                    fail_once(ctx).await?;
                    assert_eq!(ctx.spawn(async { 42 })?.await?, 42);
                    Ok(())
                })
                .await?;

            for expected in ["Context", "实例"] {
                let actual = events.try_recv().expect("异常回调已执行");
                assert_eq!(actual, expected);
                println!("{actual} 回调收到异常");
            }
            println!("后续任务仍能返回 42");
            Ok(())
        })
        .await
}
