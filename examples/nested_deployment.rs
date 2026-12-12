//! 根部署 Application 启动直接子部署 Lookup，停止 Application 会等待 Lookup 析构。
//! cargo run --example nested_deployment
mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use vertx_rs::{
    Result, Verticle, Vertx, VertxError, VertxRuntime, WorkerVerticle, eventbus::RequestAddress,
};

const LOOKUP: RequestAddress<(), u32> = RequestAddress::new("lookup");

struct Lookup {
    dropped: Arc<AtomicBool>,
}

impl WorkerVerticle for Lookup {
    async fn start(&mut self, vertx: &vertx_rs::WorkerContext) -> Result<()> {
        vertx
            .request_consumer(&LOOKUP)?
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
    async fn start(&mut self, vertx: &vertx_rs::LocalContext) -> Result<()> {
        let dropped = self.lookup_dropped.clone();

        vertx.deploy_worker(Lookup { dropped }).await?;
        Ok(())
    }

    async fn stop(&mut self, _vertx: &vertx_rs::StopContext) -> Result<()> {
        assert!(self.lookup_dropped.load(Ordering::Acquire));
        println!("lookup was cleaned up before its parent stopped");
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    let application = Application {
        lookup_dropped: Arc::new(AtomicBool::new(false)),
    };

    let app = vertx.deploy(application).await?;
    let bus = vertx.event_bus();

    assert_eq!(bus.request(&LOOKUP, ()).await?, 42);

    app.stop().await?;

    let reply_after_stop = bus.request(&LOOKUP, ()).await;
    assert!(
        matches!(reply_after_stop, Err(VertxError::NoConsumer(address)) if address == LOOKUP.address())
    );
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let mut runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    support::run_and_close(&mut runtime, run).await
}
