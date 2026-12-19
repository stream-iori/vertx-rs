use crate::{EventLoopContext, Result, StopContext, WorkerContext};
use std::future::{Future, ready};

/// An EventLoop deployment. Construction on the loop and all subsequent
/// lifecycle polls and destruction use the same OS thread.
pub trait Verticle: 'static {
    /// Called once on the target Context before startup unless the builder sets a name.
    /// Defaults to the Rust type name. Multiple deployments may share a name.
    fn name(&self) -> &str {
        std::any::type_name::<Self>()
    }

    /// Initializes the deployment with its instance. Successful return makes it ready.
    fn start(&mut self, ctx: &EventLoopContext) -> impl Future<Output = Result<()>>;

    /// Releases application resources after managed work has drained.
    fn stop(&mut self, _ctx: &StopContext) -> impl Future<Output = Result<()>> {
        ready(Ok(()))
    }
}

/// Worker executions may migrate threads, but ordinary polls sharing a
/// logical context are serialized. Blocking closures are separately ordered.
///
/// ```compile_fail,E0277
/// use vertx_rs::{Result, WorkerContext, WorkerVerticle};
/// struct Service;
/// impl WorkerVerticle for Service {
///     async fn start(&mut self, _ctx: &WorkerContext) -> Result<()> {
///         let local = std::rc::Rc::new(1);
///         tokio::task::yield_now().await;
///         assert_eq!(*local, 1);
///         Ok(())
///     }
/// }
/// ```
pub trait WorkerVerticle: Send + 'static {
    /// Called once on the target Context before startup unless the builder sets a name.
    /// Defaults to the Rust type name. Multiple deployments may share a name.
    fn name(&self) -> &str {
        std::any::type_name::<Self>()
    }

    /// Initializes the deployment with its instance on the Worker pool.
    fn start(&mut self, ctx: &WorkerContext) -> impl Future<Output = Result<()>> + Send;

    /// Releases application resources after managed work has drained.
    fn stop(&mut self, _ctx: &StopContext) -> impl Future<Output = Result<()>> + Send {
        ready(Ok(()))
    }
}
