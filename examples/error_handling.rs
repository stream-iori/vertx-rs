//! 异步观察消息处理错误。普通任务的业务错误由等待者处理。
//! cargo run --example error_handling
use vertx_rs::{
    Result, VertxError, VertxRuntime, diagnostics::ErrorSource, eventbus::MessageAddress,
};

const INPUT: MessageAddress<u8> = MessageAddress::new("readings");

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    let mut errors = runtime.take_error_events().unwrap();
    runtime
        .run(async |vx| {
            vx.deploy_fn(async |ctx| {
                ctx.consumer(&INPUT)?.handler(|message| {
                    if message.into_body() == 0 {
                        return Err(VertxError::Other("invalid reading".into()));
                    }
                    Ok(())
                })?;
                Ok(())
            })
            .await?;
            vx.event_bus().send(&INPUT, 0).await?;
            let event = errors.recv().await.unwrap();
            assert_eq!(event.source, ErrorSource::Message);
            println!("{:?} {}", event.deployment_id, event.error);
            let output = vx.spawn(async { Err::<(), _>("missing reading") })?.await?;
            assert_eq!(output, Err("missing reading"));
            Ok(())
        })
        .await?;
    assert!(errors.recv().await.is_none());
    Ok(())
}
