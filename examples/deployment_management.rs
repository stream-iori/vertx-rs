//! cargo run --example deployment_management

use vertx_rs::{EventLoopContext, Result, Verticle, VertxRuntime};

struct Catalog;

impl Verticle for Catalog {
    fn name(&self) -> &str {
        "catalog"
    }

    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        ctx.deploy_worker_with_start(|_| async { Ok(()) }).await?;
        Ok(())
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::try_new()?;
    runtime
        .run(async |vertx| {
            let id = vertx.deploy(Catalog).await?.id();
            for deployment in vertx.deployments() {
                println!("{} {}", deployment.id(), deployment.name());
            }
            let catalog = vertx.deployment(id).expect("服务已就绪");
            catalog.stop().await?;
            assert!(vertx.deployments().is_empty());
            Ok(())
        })
        .await
}
