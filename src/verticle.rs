use crate::{EventLoopContext, Result, StopContext};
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
