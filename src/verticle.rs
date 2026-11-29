use crate::{Result, Vertx};
use std::future::{Future, ready};

/// A deployment whose construction, lifecycle, tasks and destruction stay on
/// one OS thread. Start message loops with [`Vertx::spawn_local`].
///
/// ```
/// use vertx_rs::{RequestAddress, Result, Verticle, Vertx, VertxError};
/// const GREET: RequestAddress<String, String> = RequestAddress::new("greet");
/// struct Service(std::rc::Rc<String>);
/// impl Verticle for Service {
///     async fn start(&mut self, vertx: &Vertx) -> Result<()> {
///         let prefix = self.0.clone();
///         let mut inbox = vertx.event_bus().request_consumer(&GREET)?;
///         vertx.spawn_local(async move {
///             while let Some(message) = inbox.recv().await? {
///                 tokio::task::yield_now().await;
///                 let greeting = format!("{prefix} {}", message.body());
///                 match message.reply(greeting) {
///                     Ok(()) | Err(VertxError::ReplyClosed) => {}
///                     Err(error) => return Err(error),
///                 }
///             }
///             Ok(())
///         })?;
///         Ok(())
///     }
/// }
/// ```
pub trait Verticle: 'static {
    /// Initializes the deployment with its instance. Successful return makes it ready.
    fn start(&mut self, vertx: &Vertx) -> impl Future<Output = Result<()>>;

    /// Releases application resources after managed work has drained.
    fn stop(&mut self, _vertx: &Vertx) -> impl Future<Output = Result<()>> {
        ready(Ok(()))
    }
}
/// Worker executions may migrate threads, but ordinary polls sharing a
/// logical context are serialized. Blocking closures are separately ordered.
///
/// ```compile_fail,E0277
/// use vertx_rs::{Result, Vertx, WorkerVerticle};
/// struct Service;
/// impl WorkerVerticle for Service {
///     async fn start(&mut self, _vertx: &Vertx) -> Result<()> {
///         let local = std::rc::Rc::new(1);
///         tokio::task::yield_now().await;
///         assert_eq!(*local, 1);
///         Ok(())
///     }
/// }
/// ```
pub trait WorkerVerticle: Send + 'static {
    /// Initializes the deployment with its instance on the Worker pool.
    fn start(&mut self, vertx: &Vertx) -> impl Future<Output = Result<()>> + Send;

    /// Releases application resources after managed work has drained.
    fn stop(&mut self, _vertx: &Vertx) -> impl Future<Output = Result<()>> + Send {
        ready(Ok(()))
    }
}
