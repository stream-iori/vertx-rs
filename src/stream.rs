//! Pull-based transfers executed by the caller's Future. No tasks or threads
//! are created here. Await a transfer in the current execution, or submit it
//! as a local task on an EventLoop with [`crate::EventLoopContext::spawn`].
use crate::VertxError;

/// Transfer and optional cleanup failure without erasing the original type.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PipeError<E> {
    /// Reading, writing or flushing failed.
    #[error("transfer failed: {0}")]
    Transfer(#[source] E),
    /// The transfer completed but closing failed.
    #[error("close failed: {0}")]
    Close(#[source] E),
    /// Both transfer and cleanup failed.
    #[error("transfer failed: {cause}, close failed: {close}")]
    TransferAndClose {
        /// First transfer failure.
        #[source]
        cause: E,
        /// Additional failure during close.
        close: E,
    },
}
impl From<PipeError<VertxError>> for VertxError {
    fn from(error: PipeError<VertxError>) -> Self {
        match error {
            PipeError::Transfer(e) | PipeError::Close(e) => e,
            PipeError::TransferAndClose { cause, close } => Self::LifecycleFailed {
                cause: Box::new(cause),
                cleanup: vec![close],
            },
        }
    }
}

use futures::{Sink, Stream};
use std::future::poll_fn;
use std::pin::pin;

/// Normal EOF always flushes. By default both success and failure also close
/// the sink. Drop/abort cannot await asynchronous cleanup.
#[derive(Debug, Clone, Copy)]
#[must_use = "pass the configured options to the operation"]
pub struct PipeOptions {
    close_on_success: bool,
    close_on_failure: bool,
}
impl Default for PipeOptions {
    fn default() -> Self {
        Self {
            close_on_success: true,
            close_on_failure: true,
        }
    }
}

impl PipeOptions {
    /// Controls whether a successful transfer closes the sink after flushing.
    pub fn with_close_on_success(mut self, close_on_success: bool) -> Self {
        self.close_on_success = close_on_success;
        self
    }

    /// Close after a successful EOF flush (default true).
    pub fn close_on_success(&self) -> bool {
        self.close_on_success
    }

    /// Controls whether a failed transfer attempts to close the sink.
    pub fn with_close_on_failure(mut self, close_on_failure: bool) -> Self {
        self.close_on_failure = close_on_failure;
        self
    }

    /// Attempt close after a read/readiness/write/flush error (default true).
    pub fn close_on_failure(&self) -> bool {
        self.close_on_failure
    }
}

/// Transfer items in order, with at most one item awaiting admission. Does not
/// require Send or Unpin and does not change the current Context.
///
/// ```
/// use futures::{SinkExt, StreamExt, channel::mpsc};
/// use vertx_rs::{Result, VertxError, stream::pipe_to};
///
/// # fn main() -> Result<()> {
/// # futures::executor::block_on(async {
/// let source = futures::stream::iter([Ok(1u32), Ok(2)]);
/// let (sender, mut receiver) = mpsc::channel(2);
/// let destination = sender.sink_map_err(|error| VertxError::other(error.to_string()));
/// pipe_to(source, destination).await?;
/// assert_eq!(receiver.next().await, Some(1));
/// assert_eq!(receiver.next().await, Some(2));
/// # Ok(())
/// # })
/// # }
/// ```
pub async fn pipe_to<T, S, K, E>(source: S, sink: K) -> Result<(), PipeError<E>>
where
    S: Stream<Item = Result<T, E>>,
    K: Sink<T, Error = E>,
{
    pipe_to_with_options(source, sink, PipeOptions::default()).await
}
/// Transfer with explicit ending policy. Even with close_on_success=false, EOF
/// waits for flush. If transfer and close fail, preserve both errors.
/// Cancellation drops an unsent item and reservations; previously admitted
/// messages/writes are not retracted. Rust panics follow the caller's executor
/// policy and Drop, rather than asynchronous failure cleanup.
pub async fn pipe_to_with_options<T, S, K, E>(
    source: S,
    sink: K,
    options: PipeOptions,
) -> Result<(), PipeError<E>>
where
    S: Stream<Item = Result<T, E>>,
    K: Sink<T, Error = E>,
{
    let mut source = pin!(source);
    let mut sink = pin!(sink);
    let outcome = async {
        let mut batch = 0;
        while let Some(item) = poll_fn(|cx| source.as_mut().poll_next(cx)).await {
            let item = item?;
            poll_fn(|cx| sink.as_mut().poll_ready(cx)).await?;
            sink.as_mut().start_send(item)?;
            batch += 1;
            if batch == 64 {
                batch = 0;
                // Even always-ready custom streams/sinks must yield to other
                // Context tasks. This does not require a particular executor.
                let mut yielded = false;
                poll_fn(|cx| {
                    if yielded {
                        std::task::Poll::Ready(())
                    } else {
                        yielded = true;
                        cx.waker().wake_by_ref();
                        std::task::Poll::Pending
                    }
                })
                .await;
            }
        }
        tracing::trace!(stage = "flush", "pipe stage");
        poll_fn(|cx| sink.as_mut().poll_flush(cx)).await
    }
    .await;
    let close = if outcome.is_ok() {
        options.close_on_success()
    } else {
        options.close_on_failure()
    };
    if close {
        tracing::trace!(stage = "close", "pipe stage");
        if let Err(error) = poll_fn(|cx| sink.as_mut().poll_close(cx)).await {
            return Err(match outcome {
                Ok(()) => PipeError::Close(error),
                Err(cause) => PipeError::TransferAndClose {
                    cause,
                    close: error,
                },
            });
        }
    }
    outcome.map_err(PipeError::Transfer)
}
