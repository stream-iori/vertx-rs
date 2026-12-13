//! 提交前分组限额，许可随实际工作释放。
//! cargo run --example admission_limits
use std::{
    sync::{Arc, mpsc},
    time::Duration,
};
use tokio::{
    sync::{Semaphore, oneshot},
    time::{Instant, timeout_at},
};
use vertx_rs::{Result, VertxRuntime};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::builder().worker_threads(2).build()?;
    runtime
        .run(async |vertx| {
            let files = Arc::new(Semaphore::new(1));
            let controls = Arc::new(Semaphore::new(1));
            let ctx = vertx.new_context()?;
            let (started, ready) = oneshot::channel();
            let (release, wait) = mpsc::channel();

            let permit = files.clone().try_acquire_owned().unwrap();
            let job = ctx.spawn_blocking(move || {
                let _permit = permit;
                let _ = started.send(());
                wait.recv_timeout(Duration::from_secs(5))
                    .expect("文件作业等待超时");
            })?;
            ready.await.unwrap();
            drop(job);
            assert!(files.clone().try_acquire_owned().is_err());

            let deadline = Instant::now() + Duration::from_millis(10);
            let admission = timeout_at(deadline, files.clone().acquire_owned());
            assert!(matches!(
                ctx.run_until_stopping(admission).await,
                Some(Err(_))
            ));

            let control = controls.try_acquire_owned().unwrap();
            let answer = ctx
                .spawn_blocking(move || {
                    let _permit = control;
                    42
                })?
                .await?;
            assert_eq!(answer, 42);
            println!("文件组已满，控制作业完成");

            release.send(()).unwrap();
            let permit = files.clone().acquire_owned().await.unwrap();
            // 在停止时唤醒等许可的任务。此处故意持有最后一个名额。
            let (report, stopped) = oneshot::channel();
            let deployment = vertx
                .deployer()
                .start(async move |ctx| {
                    let wait = ctx.run_until_stopping(files.acquire_owned());
                    ctx.spawn(async move {
                        let _ = report.send(wait.await.is_none());
                    })?;
                    Ok(())
                })
                .await?;
            deployment.stop().await?;
            assert!(stopped.await.unwrap());
            drop(permit);
            println!("文件作业结束后许可归还，停止唤醒等待者");
            Ok(())
        })
        .await
}
