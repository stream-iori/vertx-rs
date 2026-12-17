//! cargo run --example deployment_management

use vertx_rs::{EventLoopContext, Result, Verticle, Vertx};

struct Catalog;

impl Verticle for Catalog {
    fn name(&self) -> &str {
        "catalog"
    }

    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        ctx.deployer().start_worker(|_| async { Ok(()) }).await?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    let id = vertx.deploy(Catalog).await?.id();
    for deployment in vertx.deployments() {
        println!("{} {}", deployment.id(), deployment.name());
    }
    let catalog = vertx.deployment(id).expect("服务已就绪");
    catalog.stop().await?;
    assert!(vertx.deployments().is_empty());
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
