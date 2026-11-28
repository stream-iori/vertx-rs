//! Business APIs for code running in a managed Vertx execution.
//!
//! A lifecycle callback, managed task, or blocking closure uses its own
//! instance and scope. Calls outside managed execution, including from raw
//! Tokio tasks, return [`VertxError::NoCurrentExecution`] for operations that
//! require an owner. Use [`crate::Vertx`] to choose an instance explicitly.

use super::VertxInner;
use super::deploy::DeploymentTarget;
use super::services;
use crate::context::Context;
use crate::{
    Deployment, DeploymentGroup, DeploymentOptions, EventBus, Periodic, Result, TaskHandle,
    TcpConnection, TcpIncoming, TcpServer, TcpServerOptions, Timer, Verticle, VertxError,
    WorkerVerticle,
};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

fn with_context<T>(inspect: impl FnOnce(&Context) -> Result<T>) -> Result<T> {
    Context::with_current(|current| inspect(current.ok_or(VertxError::NoCurrentExecution)?))
}

fn context() -> Result<Context> {
    Context::current().ok_or(VertxError::NoCurrentExecution)
}

fn event_loop_context() -> Result<Context> {
    let ctx = context()?;
    ctx.ensure_current_event_loop_context()?;
    Ok(ctx)
}

fn instance() -> Result<Arc<VertxInner>> {
    with_context(|ctx| ctx.instance().ok_or(VertxError::VertxClosed))
}

fn deployment_target() -> Result<DeploymentTarget> {
    with_context(|ctx| Ok(DeploymentTarget::from_context(ctx)))
}

/// Returns the current instance's EventBus. Subscribers register with their
/// owning scope when they are created.
pub fn event_bus() -> Result<EventBus> {
    instance()?.event_bus()
}

/// Queues a Send future in the current scope and executor.
/// Dropping the result handle detaches the waiter.
pub fn spawn<F, T>(future: F) -> Result<TaskHandle<T>>
where
    F: Future<Output = Result<T>> + Send + 'static,
    T: Send + 'static,
{
    context()?.spawn(future)
}

/// Queues a local future on the current scope's EventLoop. Both the future and
/// its output can hold non-Send values. Requires the owning EventLoop thread.
///
/// ```
/// use std::rc::Rc;
/// use vertx_rs::{Result, Verticle, managed};
///
/// struct Service;
/// impl Verticle for Service {
///     async fn start(&mut self) -> Result<()> {
///         let local = Rc::new(42);
///         let task = managed::spawn_local(async move {
///             tokio::task::yield_now().await;
///             Ok(local)
///         })?;
///         assert_eq!(*task.await?, 42);
///         Ok(())
///     }
/// }
/// ```
pub fn spawn_local<F, T>(future: F) -> Result<TaskHandle<T>>
where
    F: Future<Output = Result<T>> + 'static,
    T: 'static,
{
    context()?.spawn_local(future)
}

/// Waits for a delay measured from this call. Stopping the owning scope
/// returns [`VertxError::TimerCancelled`]. Polling requires a Tokio time driver.
pub fn sleep(delay: Duration) -> impl Future<Output = Result<()>> + Send + 'static {
    let timer = timer(delay);
    async move { timer?.await }
}

/// Creates a cancellable one-shot timer. Its scope and deadline are fixed at
/// this call. Polling requires a Tokio time driver.
pub fn timer(delay: Duration) -> Result<Timer> {
    let cancel = with_context(|ctx| services::timer_cancellation(ctx.scope()))?;
    Timer::new(delay, cancel)
}

/// Creates a periodic timer with Skip policy and a positive period.
/// The scope and initial deadline are fixed at this call.
pub fn periodic(initial_delay: Duration, period: Duration) -> Result<Periodic> {
    let cancel = with_context(|ctx| services::timer_cancellation(ctx.scope()))?;
    Periodic::new(initial_delay, period, cancel)
}

/// Runs a closure on the Worker pool, FIFO per source execution. The source
/// is captured at this call. Already-started work finishes if the waiter is
/// dropped. First polling an ordered call from an ordered closure of the same
/// source returns [`VertxError::WouldDeadlock`].
pub fn execute_blocking<F, T>(operation: F) -> impl Future<Output = Result<T>> + Send + 'static
where
    F: FnOnce() -> Result<T> + Send + 'static,
    T: Send + 'static,
{
    let ctx = context();
    async move { ctx?.execute_blocking(operation).await }
}

/// Runs a closure on the Worker pool without the source's FIFO slot.
/// Source selection and cancellation follow [`execute_blocking`].
pub fn execute_blocking_unordered<F, T>(
    operation: F,
) -> impl Future<Output = Result<T>> + Send + 'static
where
    F: FnOnce() -> Result<T> + Send + 'static,
    T: Send + 'static,
{
    let ctx = context();
    async move { ctx?.execute_blocking_unordered(operation).await }
}

/// Returns a read-only signal for stopping the scope selected at this call.
/// The signal can be moved into a task.
pub fn stopping() -> Result<impl Future<Output = ()> + Send + 'static> {
    let cancel = with_context(|ctx| Ok(ctx.scope().cancel.clone()))?;
    Ok(cancel.cancelled_owned())
}

/// Returns the current deployment. Instance-level work and code outside
/// managed execution return `None`.
pub fn deployment() -> Option<Deployment> {
    Context::with_current(|current| current.and_then(Context::deployment))
}

/// Deploys a Verticle on an EventLoop of the current instance.
/// The current deployment, if present, becomes its parent. The owner is
/// selected at this call and submission happens on first poll.
pub fn deploy<F, V>(factory: F) -> impl Future<Output = Result<Deployment>> + Send + 'static
where
    F: FnOnce() -> V + Send + 'static,
    V: Verticle,
{
    let target = deployment_target();
    async move { target?.deploy(factory).await }
}

/// Deploys a Worker Verticle. Ownership and cancellation follow [`deploy`].
pub fn deploy_worker<F, V>(factory: F) -> impl Future<Output = Result<Deployment>> + Send + 'static
where
    F: FnOnce() -> V + Send + 'static,
    V: WorkerVerticle,
{
    let target = deployment_target();
    async move { target?.deploy_worker(factory).await }
}

/// Deploys a group of Verticles with shared typed configuration. All members
/// use the owner selected at this call. A startup failure rolls the group back.
pub fn deploy_with<F, V, C>(
    factory: F,
    options: DeploymentOptions<C>,
) -> impl Future<Output = Result<DeploymentGroup>> + Send + 'static
where
    F: Fn(Arc<C>) -> V + Send + Sync + 'static,
    V: Verticle,
    C: Send + Sync + 'static,
{
    let target = deployment_target();
    async move { target?.deploy_with(factory, options).await }
}

/// Deploys a group of Worker Verticles. Ownership and rollback follow
/// [`deploy_with`].
pub fn deploy_worker_with<F, V, C>(
    factory: F,
    options: DeploymentOptions<C>,
) -> impl Future<Output = Result<DeploymentGroup>> + Send + 'static
where
    F: Fn(Arc<C>) -> V + Send + Sync + 'static,
    V: WorkerVerticle,
    C: Send + Sync + 'static,
{
    let target = deployment_target();
    async move { target?.deploy_worker_with(factory, options).await }
}

/// Starts a managed TCP service in the current scope, which must have an
/// assigned EventLoop. Dropping the startup future cancels unclaimed startup.
pub fn serve_tcp<F>(
    addr: SocketAddr,
    options: TcpServerOptions,
    handler: F,
) -> impl Future<Output = Result<TcpServer>> + Send + 'static
where
    F: for<'a> AsyncFn(TcpConnection<'a>) -> Result<()> + Send + 'static,
{
    let ctx = context();
    async move { services::serve_tcp(ctx?, addr, options, handler).await }
}

/// Starts a managed TCP service with a handler that may hold non-Send state.
/// Call and poll the startup future in the same owning EventLoop execution.
pub fn serve_tcp_local<F>(
    addr: SocketAddr,
    options: TcpServerOptions,
    handler: F,
) -> impl Future<Output = Result<TcpServer>> + 'static
where
    F: for<'a> AsyncFn(TcpConnection<'a>) -> Result<()> + 'static,
{
    let ctx = event_loop_context();
    async move { ctx?.serve_tcp(addr, options, handler).await }
}

/// Registers a shared TCP listener on the current EventLoop. Poll the startup
/// and accept connections in the same owning execution.
pub fn listen_tcp(addr: SocketAddr) -> impl Future<Output = Result<TcpIncoming>> + 'static {
    let ctx = event_loop_context();
    async move { ctx?.listen_tcp(addr).await }
}

/// Requests ordinary shutdown of the current instance and returns immediately.
/// Observe completion from outside the instance using [`crate::Vertx::wait_closed`].
pub fn request_close() -> Result<()> {
    instance()?.request_close()
}

/// Requests shutdown of the current instance after draining selected services.
/// See [`crate::Vertx::request_shutdown`] for service selection and deadlines.
pub fn request_shutdown(services: &[TcpServer], grace: Duration) -> Result<()> {
    instance()?.request_shutdown(services, grace)
}
