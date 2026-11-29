//! 根部署 Application 启动直接子部署 Lookup，停止 Application 会等待 Lookup 析构。
//! cargo run --example nested_deployment
mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use vertx_rs::{RequestAddress, Result, Verticle, Vertx, VertxError, WorkerVerticle};

const LOOKUP: RequestAddress<(), u32> = RequestAddress::new("lookup");

struct Lookup(Arc<AtomicBool>);

impl WorkerVerticle for Lookup {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let mut requests = vertx.event_bus().consumer(&LOOKUP)?;
        vertx.run_on_context(move |_| async move {
            while let Some(request) = requests.recv().await? {
                support::ignore_late_reply(request.reply(42))?;
            }
            Ok(())
        })?;
        Ok(())
    }
}

impl Drop for Lookup {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

struct Application {
    lookup_dropped: Arc<AtomicBool>,
}

impl Verticle for Application {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let dropped = self.lookup_dropped.clone();
        vertx.deploy_worker(move || Lookup(dropped)).await?;
        Ok(())
    }

    async fn stop(&mut self, _vertx: &Vertx) -> Result<()> {
        assert!(self.lookup_dropped.load(Ordering::Acquire));
        println!("lookup was cleaned up before its parent stopped");
        Ok(())
    }
}

async fn run(vx: &Vertx) -> Result<()> {
    let app = vx
        .deploy(|| Application {
            lookup_dropped: Arc::new(AtomicBool::new(false)),
        })
        .await?;
    let bus = vx.event_bus();
    assert_eq!(bus.request(&LOOKUP, ()).await?, 42);
    app.stop().await?;
    assert!(
        matches!(bus.request(&LOOKUP, ()).await, Err(VertxError::NoConsumer(address)) if address == LOOKUP.address())
    );
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    let outcome = support::bounded(run(&vx)).await;
    support::finish(&vx, outcome).await
}
