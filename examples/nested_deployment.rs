//! 根部署 Application 启动直接子部署 Lookup，停止 Application 会等待 Lookup 析构。
//! cargo run --example nested_deployment
mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use vertx_rs::{RequestAddress, Result, Verticle, Vertx, VertxError, WorkerVerticle};

const LOOKUP: RequestAddress<(), u32> = RequestAddress::new("lookup");

struct Lookup {
    dropped: Arc<AtomicBool>,
}

impl WorkerVerticle for Lookup {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        vertx
            .event_bus()
            .consumer(&LOOKUP)?
            .handler(|request| support::ignore_late_reply(request.reply(42)))?;
        Ok(())
    }
}

impl Drop for Lookup {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::Release);
    }
}

struct Application {
    lookup_dropped: Arc<AtomicBool>,
}

impl Verticle for Application {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let dropped = self.lookup_dropped.clone();
        // let deployment = vertx.deploy_worker(|| Lookup { dropped });
        // let deployment_result = deployment.await;
        // deployment_result?;
        vertx.deploy_worker(|| Lookup { dropped }).await?;
        Ok(())
    }

    async fn stop(&mut self, _vertx: &Vertx) -> Result<()> {
        assert!(self.lookup_dropped.load(Ordering::Acquire));
        println!("lookup was cleaned up before its parent stopped");
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    let create_application = || Application {
        lookup_dropped: Arc::new(AtomicBool::new(false)),
    };
    // let deployment = vertx.deploy(create_application);
    // let deployment_result = deployment.await;
    // let app = deployment_result?;
    let app = vertx.deploy(create_application).await?;
    let bus = vertx.event_bus();

    // let request = bus.request(&LOOKUP, ());
    // let reply_result = request.await;
    // let reply = reply_result?;
    // assert_eq!(reply, 42);
    assert_eq!(bus.request(&LOOKUP, ()).await?, 42);

    // let stopping = app.stop();
    // let stop_result = stopping.await;
    // stop_result?;
    app.stop().await?;

    // let request = bus.request(&LOOKUP, ());
    // let reply_after_stop = request.await;
    let reply_after_stop = bus.request(&LOOKUP, ()).await;
    assert!(
        matches!(reply_after_stop, Err(VertxError::NoConsumer(address)) if address == LOOKUP.address())
    );
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    // let scenario = run(&vertx);
    // let run_and_close = support::run_and_close(&vertx, scenario);
    // run_and_close.await
    support::run_and_close(&vertx, run(&vertx)).await
}
