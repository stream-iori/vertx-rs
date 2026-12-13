use crate::{Result, VertxError};
use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use tokio::sync::{oneshot, watch};

pub(crate) async fn wait_for_completion(
    mut done: watch::Receiver<Option<Result<()>>>,
    on_closed: impl FnOnce() -> VertxError,
) -> Result<()> {
    loop {
        if let Some(result) = done.borrow_and_update().clone() {
            return result;
        }
        if done.changed().await.is_err() {
            return Err(on_closed());
        }
    }
}

pub(crate) async fn wait_with_context_check<T>(
    check: impl Fn() -> Result<()>,
    future: impl Future<Output = Result<T>>,
) -> Result<T> {
    let mut future = pin!(future);
    poll_fn(|cx| match check() {
        Ok(()) => future.as_mut().poll(cx),
        Err(error) => Poll::Ready(Err(error)),
    })
    .await
}

/// Process-unique identifier, shared by the handle, logs and diagnostic records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TaskId(pub(crate) u64);
impl TaskId {
    pub(crate) fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}
impl std::fmt::Display for TaskId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "task#{}", self.0)
    }
}

/// Executors expose cancellation metadata without exposing their scheduler types.
pub(crate) trait TaskControl: Send + Sync {
    fn would_deadlock(&self) -> bool {
        false
    }
    fn abort(&self);
    fn is_finished(&self) -> bool;
}
/// Awaiting yields one `Result<T>` after user state destruction.
/// Dropping the handle detaches the waiter; it does not cancel the task.
/// Use [`Self::abort`] or stop the owning deployment to request cancellation.
pub(crate) struct ManagedTask<T> {
    id: TaskId,
    backend: TaskBackend<T>,
    abort: AbortHandle,
}
enum TaskBackend<T> {
    Tokio(tokio::task::JoinHandle<Result<T>>),
    Channel(oneshot::Receiver<Result<T>>),
}
/// Cancellation takes effect on the owning executor after an active poll returns.
#[derive(Clone)]
pub struct AbortHandle {
    control: Control,
}

#[derive(Clone)]
enum Control {
    // Tokio already shares the task allocation through its own abort handle.
    Tokio(tokio::task::AbortHandle),
    Managed(Arc<dyn TaskControl>),
}

impl AbortHandle {
    pub(crate) fn managed(control: Arc<dyn TaskControl>) -> Self {
        Self {
            control: Control::Managed(control),
        }
    }

    /// Requests cancellation on the owning executor without preempting an active poll.
    /// User state destruction precedes the finished state.
    pub fn abort(&self) {
        match &self.control {
            Control::Tokio(handle) => handle.abort(),
            Control::Managed(handle) => handle.abort(),
        }
    }
    /// Returns true after the executor has destroyed the user Future.
    pub fn is_finished(&self) -> bool {
        match &self.control {
            Control::Tokio(handle) => handle.is_finished(),
            Control::Managed(handle) => handle.is_finished(),
        }
    }
    fn would_deadlock(&self) -> bool {
        matches!(&self.control, Control::Managed(handle) if handle.would_deadlock())
    }
}

/// Tracks live tasks and covers a submission whose abort handle arrives late.
#[derive(Default)]
pub(crate) struct ActiveTasks {
    entries: HashMap<TaskId, Option<AbortHandle>>,
    aborting: bool,
}

impl ActiveTasks {
    pub fn register(&mut self, id: TaskId) {
        assert!(self.entries.insert(id, None).is_none(), "duplicate task ID");
    }

    /// Returns true if the caller must abort this handle after unlocking.
    pub fn attach(&mut self, id: TaskId, handle: &AbortHandle) -> bool {
        let Some(entry) = self.entries.get_mut(&id) else {
            return false;
        };
        if self.aborting {
            return true;
        }
        assert!(entry.is_none(), "abort handle already attached");
        *entry = Some(handle.clone());
        false
    }

    pub fn remove(&mut self, id: TaskId) -> Option<AbortHandle> {
        self.entries.remove(&id).flatten()
    }

    pub fn take_abort_handles(&mut self) -> Vec<AbortHandle> {
        self.aborting = true;
        self.entries.values_mut().filter_map(Option::take).collect()
    }
}
impl<T> ManagedTask<T> {
    pub(crate) fn from_channel(
        id: TaskId,
        receiver: oneshot::Receiver<Result<T>>,
        control: Arc<dyn TaskControl>,
    ) -> Self {
        Self {
            id,
            backend: TaskBackend::Channel(receiver),
            abort: AbortHandle {
                control: Control::Managed(control),
            },
        }
    }
    pub(crate) fn from_tokio(id: TaskId, handle: tokio::task::JoinHandle<Result<T>>) -> Self {
        let control = Control::Tokio(handle.abort_handle());
        Self {
            id,
            backend: TaskBackend::Tokio(handle),
            abort: AbortHandle { control },
        }
    }
    /// Returns the process-unique ID shared with diagnostics and logs.
    pub fn id(&self) -> TaskId {
        self.id
    }
    /// Requests cancellation on the owning executor. An active poll may
    /// finish the task and return its result before cancellation takes effect.
    pub fn abort(&self) {
        self.abort.abort();
    }
    /// Returns a cloneable cancellation handle that does not keep pool threads alive.
    pub(crate) fn abort_handle(&self) -> AbortHandle {
        self.abort.clone()
    }
    /// Returns true after user Future destruction, including cancellation.
    pub fn is_finished(&self) -> bool {
        self.abort.is_finished()
    }
}
impl<T> Future for ManagedTask<T> {
    type Output = Result<T>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match &mut self.get_mut().backend {
            TaskBackend::Tokio(handle) => Pin::new(handle)
                .poll(cx)
                .map(|r| r.unwrap_or_else(|e| Err(e.into()))),
            TaskBackend::Channel(receiver) => Pin::new(receiver).poll(cx).map(|r| {
                r.unwrap_or_else(|_| {
                    Err(VertxError::JoinFailed("task result channel closed".into()))
                })
            }),
        }
    }
}

/// The subscriber may use the current default dispatch to release a parent
/// when its last child closes. The span itself must drop under its own dispatch,
/// even if the future never ran or the message was discarded from a queue.
#[derive(Clone)]
pub(crate) struct TraceScope {
    pub dispatch: tracing::Dispatch,
    pub span: tracing::Span,
}

impl TraceScope {
    pub fn in_scope<T>(&self, f: impl FnOnce() -> T) -> T {
        tracing::dispatcher::with_default(&self.dispatch, || self.span.in_scope(f))
    }
}

impl Drop for TraceScope {
    fn drop(&mut self) {
        if !self.span.is_disabled() {
            let _dispatch = tracing::dispatcher::set_default(&self.dispatch);
            drop(std::mem::replace(&mut self.span, tracing::Span::none()));
        }
    }
}

/// Restore the caller's dispatch after each poll and after user state drops.
pub(crate) struct TracedFuture<F> {
    future: Option<Pin<Box<F>>>,
    trace: TraceScope,
}
impl<F> TracedFuture<F> {
    pub fn new(future: F, trace: TraceScope) -> Self {
        Self {
            future: Some(Box::pin(future)),
            trace,
        }
    }
}
impl<F: Future> Future for TracedFuture<F> {
    type Output = F::Output;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        this.trace.in_scope(|| {
            this.future
                .as_mut()
                .expect("future exists until Drop")
                .as_mut()
                .poll(cx)
        })
    }
}
impl<F> Drop for TracedFuture<F> {
    fn drop(&mut self) {
        self.trace.in_scope(|| drop(self.future.take()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn completion_wait_reads_the_final_result_after_the_sender_exits() {
        let (tx, rx) = watch::channel(None);
        tx.send_replace(Some(Err(VertxError::WouldDeadlock)));
        drop(tx);
        assert!(matches!(
            wait_for_completion(rx, || VertxError::VertxClosed).await,
            Err(VertxError::WouldDeadlock)
        ));
    }

    #[tokio::test]
    async fn completion_wait_uses_the_fallback_if_the_sender_exits_without_a_result() {
        let (tx, rx) = watch::channel(None);
        drop(tx);
        assert!(matches!(
            wait_for_completion(rx, || VertxError::VertxClosed).await,
            Err(VertxError::VertxClosed)
        ));
    }
}

/// Failure of the executor to produce a task output. A user Result stays in T.
#[derive(Debug, Clone, thiserror::Error)]
#[non_exhaustive]
pub enum JoinError {
    /// Cancellation won before the task completed.
    #[error("task cancelled")]
    Cancelled,
    /// User code panicked during polling or destruction.
    #[error("task panicked: {0}")]
    Panic(String),
    /// The waiting thread or FIFO slot is needed by this task.
    #[error("waiting for this task would deadlock")]
    WouldDeadlock,
    /// The executor terminated without returning a result.
    #[error("executor failed: {0}")]
    Executor(String),
}

impl JoinError {
    /// True for a cancelled task.
    pub fn is_cancelled(&self) -> bool {
        matches!(self, Self::Cancelled)
    }
    /// True when the task panicked.
    pub fn is_panic(&self) -> bool {
        matches!(self, Self::Panic(_))
    }

    fn from_executor(error: VertxError) -> Self {
        match error {
            VertxError::TaskCancelled
            | VertxError::VertxClosed
            | VertxError::DeploymentUnavailable(_) => Self::Cancelled,
            VertxError::WouldDeadlock => Self::WouldDeadlock,
            VertxError::Panic(message) => Self::Panic(message),
            VertxError::JoinFailed(message) => Self::Executor(message),
            other => Self::Executor(other.to_string()),
        }
    }
}

impl From<JoinError> for VertxError {
    fn from(error: JoinError) -> Self {
        match error {
            JoinError::Cancelled => Self::TaskCancelled,
            JoinError::Panic(message) => Self::Panic(message),
            JoinError::WouldDeadlock => Self::WouldDeadlock,
            JoinError::Executor(message) => Self::JoinFailed(message),
        }
    }
}

/// Owned task result. Drop detaches the waiter. Waiting via a mutable
/// reference is cancellation safe. A running blocking job cannot be preempted.
///
/// ```
/// use vertx_rs::{Result, Vertx};
/// async fn work(vertx: &Vertx) -> Result<()> {
///     let task = vertx.spawn(async { Err::<(), _>("bad input") })?;
///     let output = task.await?;
///     assert_eq!(output, Err("bad input"));
///     Ok(())
/// }
/// ```
pub struct JoinHandle<T>(pub(crate) ManagedTask<T>);

impl<T> JoinHandle<T> {
    /// Identifier shared with diagnostics.
    pub fn id(&self) -> TaskId {
        self.0.id()
    }
    /// Requests cancellation without waiting.
    pub fn abort(&self) {
        self.0.abort()
    }
    /// Returns a transferable cancellation handle.
    pub fn abort_handle(&self) -> AbortHandle {
        self.0.abort_handle()
    }
    /// True after the task has released its future or closure.
    pub fn is_finished(&self) -> bool {
        self.0.is_finished()
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = std::result::Result<T, JoinError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if crate::context::current_task_id() == Some(self.id()) || self.0.abort.would_deadlock() {
            return Poll::Ready(Err(JoinError::WouldDeadlock));
        }
        Pin::new(&mut self.0)
            .poll(cx)
            .map_err(JoinError::from_executor)
    }
}
