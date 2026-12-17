//! Executor results keep their VertxError until a public TaskHandle is polled.
//! Internal consumers such as EventBus subscriptions need the original shutdown reason.

use super::{AbortHandle, TaskId};
use crate::{Result, VertxError};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::sync::oneshot;

/// Executors expose cancellation metadata without exposing their scheduler types.
pub(crate) trait TaskControl: Send + Sync {
    fn would_deadlock(&self) -> bool {
        false
    }

    fn abort(&self);

    fn is_finished(&self) -> bool;
}

#[derive(Clone)]
pub(super) enum Control {
    // Tokio already shares the task allocation through its own abort handle.
    Tokio(tokio::task::AbortHandle),
    Managed(Arc<dyn TaskControl>),
}

enum TaskBackend<T> {
    Tokio(tokio::task::JoinHandle<Result<T>>),
    Channel(oneshot::Receiver<Result<T>>),
}

/// Awaiting yields one `Result<T>` after user state destruction.
/// Dropping the handle detaches the waiter; it does not cancel the task.
/// Use [`Self::abort`] or stop the owning deployment to request cancellation.
pub(crate) struct ManagedTask<T> {
    id: TaskId,
    backend: TaskBackend<T>,
    abort: AbortHandle,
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

    pub(super) fn would_deadlock(&self) -> bool {
        matches!(&self.abort.control, Control::Managed(handle) if handle.would_deadlock())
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
