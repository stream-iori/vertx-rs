//! 父部署启动一个 Worker 服务，按 ID 停止父部署时一起清理。
//! cargo run --example deployment_management

use vertx_rs::eventbus::RequestAddress;
use vertx_rs::{
    EventLoopContext, Result, Verticle, Vertx, VertxError, WorkerContext, WorkerVerticle,
};

const LOOKUP: RequestAddress<(), u32> = RequestAddress::new("lookup");

struct Lookup;

impl WorkerVerticle for Lookup {
    async fn start(&mut self, ctx: &WorkerContext) -> Result<()> {
        ctx.vertx()
            .event_bus()
            .consumer(&LOOKUP)?
            .register(|request| request.reply(42))?;
        Ok(())
    }
}

struct Catalog;

impl Verticle for Catalog {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        // 从 ctx 部署，停止 catalog 时会一起停止 lookup。
        ctx.deployment_builder()
            .name("lookup")
            .deploy_worker(Lookup)
            .await?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    let catalog_id = vertx
        .deployment_builder()
        .name("catalog")
        .deploy(Catalog)
        .await?
        .id();
    for deployment in vertx.deployments() {
        println!("{} {}", deployment.id(), deployment.name());
    }

    let event_bus = vertx.event_bus();
    assert_eq!(event_bus.request(&LOOKUP, ()).await?, 42);

    let parent = vertx.deployment(catalog_id).expect("父部署已就绪");
    parent.stop().await?;
    assert!(vertx.deployments().is_empty());
    let result = event_bus.request(&LOOKUP, ()).await;
    assert!(matches!(result, Err(VertxError::NoConsumer(_))));
    println!("停止 catalog 后，lookup 也已停止");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
