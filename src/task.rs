mod managed;
mod registry;
mod trace;
mod wait;

#[cfg(test)]
mod tests;

use managed::Control;
pub(crate) use managed::{ManagedTask, TaskControl};
pub(crate) use registry::ActiveTasks;
pub(crate) use trace::{TraceScope, TracedFuture};
pub(crate) use wait::{wait_for_completion, wait_with_context_check};

use crate::VertxError;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};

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

/// A task submitted with [`crate::Vertx::spawn`], a context or a blocking API.
///
/// Awaiting the handle yields the task's output `T` or a [`JoinError`].
/// If the task returns a business error, it stays in `T`. A self-wait or a
/// detected blocking pool deadlock returns [`JoinError::WouldDeadlock`].
///
/// Dropping the handle lets the task continue. To keep the result when another
/// branch wins a select, await `&mut task`. To request cancellation, call
/// [`Self::abort`] and then await the handle to observe completion.
///
/// ```
/// use vertx_rs::{Vertx, task::TaskHandle};
///
/// async fn work(vertx: &Vertx) -> vertx_rs::Result<()> {
///     let task: TaskHandle<Result<(), &str>> = vertx.spawn(async { Err("bad input") })?;
///     let output = task.await?;
///     assert_eq!(output, Err("bad input"));
///     Ok(())
/// }
/// ```
pub struct TaskHandle<T>(pub(crate) ManagedTask<T>);

impl<T> TaskHandle<T> {
    /// Identifier shared with diagnostics.
    pub fn id(&self) -> TaskId {
        self.0.id()
    }

    /// Requests cancellation without waiting. An active poll can still complete
    /// successfully. A running blocking job cannot be interrupted.
    pub fn abort(&self) {
        self.0.abort()
    }

    /// Returns a transferable cancellation handle.
    pub fn abort_handle(&self) -> AbortHandle {
        self.0.abort_handle().clone()
    }

    /// True after the task has released its future or closure.
    pub fn is_finished(&self) -> bool {
        self.0.is_finished()
    }
}

impl<T> Future for TaskHandle<T> {
    type Output = std::result::Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if crate::context::current_task_id() == Some(self.id()) || self.0.would_deadlock() {
            return Poll::Ready(Err(JoinError::WouldDeadlock));
        }
        Pin::new(&mut self.0)
            .poll(cx)
            .map_err(JoinError::from_executor)
    }
}

/// Cloneable cancellation capability obtained from [`TaskHandle::abort_handle`].
/// Dropping it leaves the task running. Keep the [`TaskHandle`] to await its result.
#[derive(Clone)]
pub struct AbortHandle {
    control: Control,
}

impl AbortHandle {
    /// Requests cancellation on the owning executor without preempting an active poll.
    /// User state destruction precedes the finished state.
    pub fn abort(&self) {
        match &self.control {
            Control::Tokio(handle) => handle.abort(),
            Control::Managed(handle) => handle.abort(),
        }
    }

    /// Returns true after the executor has released the future or blocking closure.
    pub fn is_finished(&self) -> bool {
        match &self.control {
            Control::Tokio(handle) => handle.is_finished(),
            Control::Managed(handle) => handle.is_finished(),
        }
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
    Panic(crate::diagnostics::Failure),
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
            VertxError::Panic(failure) => Self::Panic(failure),
            VertxError::JoinFailed(message) => Self::Executor(message),
            other => Self::Executor(other.to_string()),
        }
    }
}

impl From<JoinError> for VertxError {
    fn from(error: JoinError) -> Self {
        match error {
            JoinError::Cancelled => Self::TaskCancelled,
            JoinError::Panic(failure) => Self::Panic(failure),
            JoinError::WouldDeadlock => Self::WouldDeadlock,
            JoinError::Executor(message) => Self::JoinFailed(message),
        }
    }
}
