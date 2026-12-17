//! 根部署 Application 启动直接子部署 Lookup，停止 Application 会等待 Lookup 析构。
//! cargo run --example nested_deployment

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use vertx_rs::{
    EventLoopContext, Result, StopContext, Verticle, Vertx, VertxError, WorkerContext,
    WorkerVerticle, eventbus::RequestAddress,
};

const LOOKUP: RequestAddress<(), u32> = RequestAddress::new("lookup");

struct Lookup {
    dropped: Arc<AtomicBool>,
}

impl WorkerVerticle for Lookup {
    async fn start(&mut self, ctx: &WorkerContext) -> Result<()> {
        ctx.vertx().event_bus().respond(&LOOKUP, |_| async { 42 })?;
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
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let dropped = self.lookup_dropped.clone();

        ctx.deploy_worker(Lookup { dropped }).await?;
        Ok(())
    }

    async fn stop(&mut self, _ctx: &StopContext) -> Result<()> {
        assert!(self.lookup_dropped.load(Ordering::Acquire));
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    let application = Application {
        lookup_dropped: Arc::new(AtomicBool::new(false)),
    };

    let deployment = vertx.deploy(application).await?;
    let event_bus = vertx.event_bus();

    assert_eq!(event_bus.request(&LOOKUP, ()).await?, 42);

    deployment.stop().await?;
    println!("子部署 Lookup 已先于父部署停止并析构");

    let reply_after_stop = event_bus.request(&LOOKUP, ()).await;
    assert!(
        matches!(reply_after_stop, Err(VertxError::NoConsumer(address)) if address == LOOKUP.address())
    );
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
