use crate::Result;
use std::future::{Future, ready};

/// A deployment whose construction, lifecycle, tasks and destruction stay on
/// one OS thread. Start message loops with [`crate::managed::spawn_local`].
///
/// ```
/// use vertx_rs::{Result, Verticle, managed};
/// struct Service(std::rc::Rc<String>);
/// impl Verticle for Service {
///     async fn start(&mut self) -> Result<()> {
///         let prefix = self.0.clone();
///         let mut inbox = managed::event_bus()?.consumer::<String>("greet")?;
///         managed::spawn_local(async move {
///             while let Some(message) = inbox.recv().await? {
///                 tokio::task::yield_now().await;
///                 let greeting = format!("{prefix} {}", message.body());
///                 message.reply(greeting)?;
///             }
///             Ok(())
///         })?;
///         Ok(())
///     }
/// }
/// ```
pub trait Verticle: 'static {
    /// Initializes the deployment. Successful return makes it ready.
    fn start(&mut self) -> impl Future<Output = Result<()>>;

    /// Releases application resources after managed work has drained.
    fn stop(&mut self) -> impl Future<Output = Result<()>> {
        ready(Ok(()))
    }
}
/// Worker executions may migrate threads, but ordinary polls sharing a
/// logical context are serialized. Blocking closures are separately ordered.
///
/// ```compile_fail,E0277
/// use vertx_rs::{Result, WorkerVerticle};
/// struct Service;
/// impl WorkerVerticle for Service {
///     async fn start(&mut self) -> Result<()> {
///         let local = std::rc::Rc::new(1);
///         tokio::task::yield_now().await;
///         assert_eq!(*local, 1);
///         Ok(())
///     }
/// }
/// ```
pub trait WorkerVerticle: Send + 'static {
    /// Initializes the deployment on the Worker pool. The future must be `Send`.
    fn start(&mut self) -> impl Future<Output = Result<()>> + Send;

    /// Releases application resources after managed work has drained.
    fn stop(&mut self) -> impl Future<Output = Result<()>> + Send {
        ready(Ok(()))
    }
}
