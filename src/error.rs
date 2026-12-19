use crate::diagnostics::{ErrorTrace, Failure, panic_error};
use std::error::Error;
use std::sync::Arc;
use std::{fmt, io};

/// Runtime, lifecycle and local messaging errors with stable categories.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum VertxError {
    /// A framework lock was poisoned. The component cannot accept new work safely.
    LockPoisoned {
        /// Stable component name, without user data.
        component: &'static str,
    },
    /// Unmodified I/O failure from user or application code.
    Io {
        /// Underlying I/O failure.
        source: Arc<io::Error>,
        /// Where the I/O failure entered the framework error type.
        trace: Arc<ErrorTrace>,
    },

    /// No consumer was registered when the address was resolved.
    NoConsumer(String),
    /// The address protocol, message body, or reply type differs from the expected one.
    TypeMismatch(String),
    /// The total request budget elapsed during admission or reply waiting.
    RequestTimeout(std::time::Duration),
    /// The other end of a one-shot reply channel has gone away.
    ReplyClosed,
    /// A consumer explicitly rejected the request with an application error.
    RequestRejected {
        /// Application-defined failure code.
        code: i32,
        /// Failure explanation supplied by the recipient.
        message: String,
    },
    /// The selected consumer queue or a channel used for transfer has closed.
    ChannelClosed(String),
    /// The owning deployment is stopping or has already finished.
    DeploymentUnavailable(crate::DeploymentId),
    /// The specified child deployment attempted to create a child of its own.
    DeploymentDepthExceeded(crate::DeploymentId),
    /// A blocking pool has reached its total running and waiting job limit.
    Overloaded {
        /// Configured pool name, or `default`.
        pool: Arc<str>,
        /// Configured maximum unfinished jobs.
        max_tasks: usize,
    },
    /// The requested blocking pool was not registered at startup.
    BlockingPoolNotFound {
        /// Requested pool name.
        name: Arc<str>,
    },
    /// The instance no longer accepts ordinary work.
    VertxClosed,
    /// The instance is draining selected services and rejects new deployments and listeners.
    VertxDraining,
    /// The operation requires a different logical Context or physical thread.
    ContextMismatch,
    /// The caller would wait for execution or cleanup that depends on itself.
    WouldDeadlock,
    /// A TCP service reached its drain deadline before cleanup completed.
    TcpDrainTimeout {
        /// Bound address of the service.
        addr: std::net::SocketAddr,
        /// Identity of the service's accept task, including on a shared address.
        task_id: crate::TaskId,
        /// Grace period that set the effective deadline.
        grace: std::time::Duration,
    },
    /// An argument violated a documented configuration bound.
    InvalidOptions(String),
    /// A socket operation failed on a managed TCP address.
    TcpIo {
        /// Socket operation, such as `bind` or `accept`.
        operation: &'static str,
        /// Local address associated with the operation.
        addr: std::net::SocketAddr,
        /// OS I/O error category for programmatic handling.
        kind: io::ErrorKind,
        /// Where the socket operation failed.
        trace: Arc<ErrorTrace>,
        /// Original operating system error.
        source: Arc<io::Error>,
    },
    /// Startup ended without a readiness result from the lifecycle driver.
    DeploymentStartFailed(Failure),
    /// A user callback or task unwound at a framework boundary.
    Panic(Failure),
    /// A managed task was aborted before producing a result.
    TaskCancelled,
    /// An executor result could not be joined or received.
    JoinFailed(String),
    /// A batch deployment failed and rollback ran for its earlier instances.
    BatchDeploymentFailed {
        /// Error that stopped the batch.
        cause: Box<VertxError>,
        /// Errors encountered while rolling back earlier instances.
        rollback: Vec<VertxError>,
    },
    /// A deployment failed during parent, group or instance cleanup.
    DeploymentCleanupFailed {
        /// Member that reported the cleanup failure.
        deployment_id: crate::DeploymentId,
        /// Original failure reported by the member.
        cause: Box<VertxError>,
    },
    /// An operation failed and its cleanup produced additional errors.
    LifecycleFailed {
        /// First failure observed by the operation.
        cause: Box<VertxError>,
        /// Subsequent failures in cleanup order.
        cleanup: Vec<VertxError>,
    },
    /// Collected failures from instance shutdown and executor cleanup.
    CleanupFailed(Vec<VertxError>),
    /// An application or runtime failure with a textual explanation.
    Other(Failure),
}

// Keep shared I/O errors cloneable without exposing Arc or Box as the cause.
impl Error for VertxError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io { source, .. } | Self::TcpIo { source, .. } => Some(source.as_ref()),
            Self::BatchDeploymentFailed { cause, .. }
            | Self::DeploymentCleanupFailed { cause, .. }
            | Self::LifecycleFailed { cause, .. } => Some(cause.as_ref()),
            _ => None,
        }
    }
}

impl fmt::Display for VertxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io { source, .. } => write!(f, "I/O error: {source}"),
            Self::NoConsumer(address) => write!(f, "no consumer registered for address: {address}"),
            Self::TypeMismatch(address) => write!(f, "message type mismatch on address: {address}"),
            Self::RequestTimeout(duration) => write!(f, "request timed out after {duration:?}"),
            Self::ReplyClosed => f.write_str("reply channel closed before response arrived"),
            Self::RequestRejected { code, message } => {
                write!(f, "request rejected ({code}): {message}")
            }
            Self::ChannelClosed(address) => write!(f, "channel closed: {address}"),
            Self::DeploymentUnavailable(id) => write!(f, "deployment {id} is unavailable"),
            Self::DeploymentDepthExceeded(id) => write!(
                f,
                "child deployment {id} cannot create another child deployment"
            ),
            Self::Overloaded { pool, max_tasks } => {
                write!(f, "blocking pool {pool} is full (limit {max_tasks})")
            }
            Self::BlockingPoolNotFound { name } => write!(f, "unknown blocking pool {name}"),
            Self::VertxClosed => f.write_str("Vertx has been closed"),
            Self::VertxDraining => f.write_str("Vertx is draining TCP services"),
            Self::ContextMismatch => {
                f.write_str("operation requires the owning Context and execution thread")
            }
            Self::WouldDeadlock => f.write_str("waiting for this operation would deadlock"),
            Self::TcpDrainTimeout {
                task_id,
                addr,
                grace,
            } => write!(
                f,
                "TCP service {task_id} on {addr} reached its drain deadline after {grace:?}"
            ),
            Self::InvalidOptions(message) => write!(f, "invalid options: {message}"),
            Self::TcpIo {
                operation,
                addr,
                source,
                ..
            } => write!(f, "TCP {operation} on {addr} failed: {source}"),
            Self::DeploymentStartFailed(failure) => write!(f, "verticle start failed: {failure}"),
            Self::Panic(failure) => write!(f, "task panicked: {failure}"),
            Self::TaskCancelled => f.write_str("task was cancelled"),
            Self::JoinFailed(message) => write!(f, "join error: {message}"),
            Self::BatchDeploymentFailed { cause, rollback } => write!(
                f,
                "batch deployment failed: {cause}; rollback failures: {rollback:?}"
            ),
            Self::DeploymentCleanupFailed {
                deployment_id,
                cause,
            } => write!(f, "{deployment_id} cleanup failed: {cause}"),
            Self::LifecycleFailed { cause, cleanup } => write!(
                f,
                "lifecycle failed: {cause}; cleanup failures: {cleanup:?}"
            ),
            Self::CleanupFailed(errors) => write!(f, "cleanup failures: {errors:?}"),
            Self::LockPoisoned { component } => write!(f, "poisoned lock in {component}"),
            Self::Other(failure) => write!(f, "other: {failure}"),
        }
    }
}

impl From<tokio::task::JoinError> for VertxError {
    fn from(e: tokio::task::JoinError) -> Self {
        if e.is_cancelled() {
            Self::TaskCancelled
        } else if e.is_panic() {
            panic_error(e.into_panic())
        } else {
            Self::JoinFailed(e.to_string())
        }
    }
}

/// Result returned by vertx-rs operations.
pub type Result<T> = std::result::Result<T, VertxError>;

/// Preserve the first failure and append subsequent lifecycle cleanup failures.
pub(crate) fn retain_failure(outcome: &mut Result<()>, error: VertxError) {
    // A rejected operation can already carry the fault observed again during teardown.
    if let VertxError::LockPoisoned { component } = &error
        && let Err(previous) = outcome.as_ref()
    {
        let same_lock = |failure: &VertxError| matches!(failure, VertxError::LockPoisoned { component: name } if name == component);
        let already_reported = match previous {
            VertxError::LifecycleFailed { cause, cleanup } => {
                same_lock(cause) || cleanup.iter().any(same_lock)
            }
            cause => same_lock(cause),
        };
        if already_reported {
            return;
        }
    }

    let previous = std::mem::replace(outcome, Ok(()));
    *outcome = Err(match previous {
        Ok(()) => error,
        Err(VertxError::LifecycleFailed { cause, mut cleanup }) => {
            cleanup.push(error);
            VertxError::LifecycleFailed { cause, cleanup }
        }
        Err(cause) => VertxError::LifecycleFailed {
            cause: Box::new(cause),
            cleanup: vec![error],
        },
    });
}

impl VertxError {
    /// Records an unexpected application failure at the calling line.
    #[track_caller]
    pub fn other(message: impl Into<String>) -> Self {
        Self::Other(Failure::new(message))
    }

    /// Records a startup failure at the calling line.
    #[track_caller]
    pub fn deployment_start_failed(message: impl Into<String>) -> Self {
        Self::DeploymentStartFailed(Failure::new(message))
    }

    /// Original stack of an unexpected failure, following the primary cause.
    /// Expected outcomes such as rejection, timeout and cancellation have no trace.
    pub fn trace(&self) -> Option<&ErrorTrace> {
        match self {
            Self::Panic(failure) | Self::Other(failure) | Self::DeploymentStartFailed(failure) => {
                failure.trace.as_deref()
            }
            Self::Io { trace, .. } | Self::TcpIo { trace, .. } => Some(trace),
            Self::BatchDeploymentFailed { cause, .. }
            | Self::DeploymentCleanupFailed { cause, .. }
            | Self::LifecycleFailed { cause, .. } => cause.trace(),
            Self::CleanupFailed(errors) => errors.first()?.trace(),
            _ => None,
        }
    }

    /// Stable machine-readable classification; does not include user payloads.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::NoConsumer(_) => "no_consumer",
            Self::TypeMismatch(_) => "type_mismatch",
            Self::RequestTimeout(_) => "request_timeout",
            Self::ReplyClosed => "reply_closed",
            Self::RequestRejected { .. } => "request_rejected",
            Self::ChannelClosed(_) => "channel_closed",
            Self::DeploymentUnavailable(_) => "deployment_unavailable",
            Self::DeploymentDepthExceeded(_) => "deployment_depth_exceeded",
            Self::Overloaded { .. } => "overloaded",
            Self::BlockingPoolNotFound { .. } => "blocking_pool_not_found",
            Self::VertxClosed => "vertx_closed",
            Self::VertxDraining => "vertx_draining",
            Self::ContextMismatch => "context_mismatch",
            Self::WouldDeadlock => "would_deadlock",
            Self::TcpDrainTimeout { .. } => "tcp_drain_timeout",
            Self::InvalidOptions(_) => "invalid_options",
            Self::Io { .. } => "io",
            Self::TcpIo { .. } => "tcp_io",
            Self::DeploymentStartFailed(_) => "deployment_start_failed",
            Self::Panic(_) => "panic",
            Self::TaskCancelled => "task_cancelled",
            Self::JoinFailed(_) => "join_failed",
            Self::BatchDeploymentFailed { .. } => "batch_deployment_failed",
            Self::DeploymentCleanupFailed { .. } => "deployment_cleanup_failed",
            Self::LifecycleFailed { .. } => "lifecycle_failed",
            Self::CleanupFailed(_) => "cleanup_failed",
            Self::LockPoisoned { .. } => "lock_poisoned",
            Self::Other(_) => "other",
        }
    }
}

impl From<io::Error> for VertxError {
    #[track_caller]
    fn from(error: io::Error) -> Self {
        Self::Io {
            source: error.into(),
            trace: ErrorTrace::capture(),
        }
    }
}

#[cfg(test)]
pub(crate) fn poison<T>(lock: &std::sync::Mutex<T>) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = lock.lock().unwrap();
        panic!("injected lock failure");
    }));
    assert!(lock.is_poisoned());
}

#[cfg(test)]
mod tests;
