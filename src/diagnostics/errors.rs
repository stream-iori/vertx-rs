use crate::{ContextId, DeploymentId, TaskId, VertxError};
use std::{
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};
use tokio::sync::mpsc;

/// Framework boundary that observed the failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorSource {
    /// Managed task panic or executor failure.
    Task,
    /// Synchronous Worker closure panic.
    Blocking,
    /// Deployment lifecycle failure.
    Lifecycle,
    /// Individual message processing failure.
    Message,
    /// TCP listener or connection task failure.
    Tcp,
}

/// Best-effort observation. The owning operation retains its original result.
#[derive(Clone, Debug)]
pub struct ErrorEvent {
    /// Time the failure was observed.
    pub at: Instant,
    /// Originating runtime.
    pub instance_id: u64,
    /// Logical execution identity.
    pub context_id: ContextId,
    /// Owning deployment when present.
    pub deployment_id: Option<DeploymentId>,
    /// Task running at observation time.
    pub task_id: Option<TaskId>,
    /// Boundary reporting this failure.
    pub source: ErrorSource,
    /// Original structured framework error.
    pub error: VertxError,
}

/// Single application reader. After shutdown, read until None to drain the buffer.
pub type ErrorEventReceiver = mpsc::Receiver<ErrorEvent>;

pub(crate) struct ErrorEvents {
    tx: Mutex<Option<mpsc::Sender<ErrorEvent>>>,
    rx: Mutex<Option<ErrorEventReceiver>>,
    lost: AtomicU64,
}

impl ErrorEvents {
    pub(crate) fn new(capacity: usize) -> Self {
        let (tx, rx) = if capacity == 0 {
            (None, None)
        } else {
            let (tx, rx) = mpsc::channel(capacity);
            (Some(tx), Some(rx))
        };
        Self {
            tx: Mutex::new(tx),
            rx: Mutex::new(rx),
            lost: AtomicU64::new(0),
        }
    }
    pub(crate) fn take(&self) -> Option<ErrorEventReceiver> {
        self.rx.lock().unwrap().take()
    }
    pub(crate) fn finish(&self) {
        let sender = self.tx.lock().unwrap().take();
        drop(sender);
    }
    pub(crate) fn lost(&self) -> u64 {
        self.lost.load(Ordering::Relaxed)
    }
    pub(crate) fn emit(&self, event: impl FnOnce() -> ErrorEvent) {
        let tx = self.tx.lock().unwrap().clone();
        if let Some(tx) = tx
            && tx.try_send(event()).is_err()
        {
            self.lost.fetch_add(1, Ordering::Relaxed);
        }
    }
}
