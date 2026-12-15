use crate::error::panic_error;
use crate::{ManagedTask, Result, TaskId, VertxError};
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::sync::oneshot;

#[derive(Default)]
struct CancelState {
    cancelled: bool,
    finished: bool,
    abort: Option<tokio::task::AbortHandle>,
}
// Only cancellation metadata crosses threads; the non-Send Future stays local.
#[derive(Default)]
pub(super) struct LocalTaskControl(Mutex<CancelState>);
impl LocalTaskControl {
    // Cancellation and completion are monotonic. Even on unwind the owner
    // must be able to finish and take the optional abort handle.
    fn state(&self) -> std::sync::MutexGuard<'_, CancelState> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(super) fn abort(&self) {
        let abort = {
            let mut state = self.state();
            if state.finished {
                return;
            }
            state.cancelled = true;
            state.abort.clone()
        };
        if let Some(abort) = abort {
            abort.abort();
        }
    }
    pub(super) fn is_finished(&self) -> bool {
        self.state().finished
    }
    pub(super) fn bind(&self, abort: tokio::task::AbortHandle) {
        let cancel = {
            let mut state = self.state();
            if state.finished {
                return;
            }
            state.abort = Some(abort.clone());
            state.cancelled
        };
        if cancel {
            abort.abort();
        }
    }
}
impl crate::task::TaskControl for LocalTaskControl {
    fn abort(&self) {
        self.abort();
    }
    fn is_finished(&self) -> bool {
        self.is_finished()
    }
}
struct Completion<T> {
    sender: Option<oneshot::Sender<Result<T>>>,
    control: Arc<LocalTaskControl>,
}
impl<T> Completion<T> {
    fn finish(&mut self, output: Result<T>) {
        let abort = {
            let mut state = self.control.state();
            state.finished = true;
            state.abort.take()
        };
        drop(abort);
        if let Some(sender) = self.sender.take() {
            // An abandoned result may itself have a panicking destructor.
            if let Err(error) = catch_unwind(AssertUnwindSafe(|| {
                let _ = sender.send(output);
            })) {
                tracing::error!(
                    error_kind = panic_error(error).kind(),
                    "local task result destructor panicked"
                );
            }
        }
    }
}
impl<T> Drop for Completion<T> {
    fn drop(&mut self) {
        if self.sender.is_some() {
            self.finish(Err(VertxError::TaskCancelled));
        }
    }
}
// The command factory already returns a TracedFuture with a pinned inner
// future. The wrapper itself is Unpin, so it needs no second box.
struct LocalTask<F: Future<Output = Result<T>>, T> {
    future: Option<F>,
    completion: Completion<T>,
}
impl<F: Future<Output = Result<T>>, T> LocalTask<F, T> {
    fn finish(&mut self, output: Result<T>) {
        let dropped = catch_unwind(AssertUnwindSafe(|| drop(self.future.take())));
        self.completion.finish(match dropped {
            Ok(()) => output,
            Err(error) => Err(panic_error(error)),
        });
    }
}
impl<F: Future<Output = Result<T>> + Unpin, T> Future for LocalTask<F, T> {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let future = this
            .future
            .as_mut()
            .expect("local task polled after completion");
        let output = match catch_unwind(AssertUnwindSafe(|| Pin::new(future).poll(cx))) {
            Ok(Poll::Pending) => return Poll::Pending,
            Ok(Poll::Ready(output)) => output,
            Err(error) => Err(panic_error(error)),
        };
        this.finish(output);
        Poll::Ready(())
    }
}
impl<F: Future<Output = Result<T>>, T> Drop for LocalTask<F, T> {
    fn drop(&mut self) {
        if self.future.is_some() {
            self.finish(Err(VertxError::TaskCancelled));
        }
    }
}
pub(super) trait Command: Send {
    fn run(self: Box<Self>);
}

pub(super) fn spawn_command<F, Fut, T>(id: TaskId, factory: F) -> (Box<dyn Command>, ManagedTask<T>)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = Result<T>> + Unpin + 'static,
    T: Send + 'static,
{
    let (sender, receiver) = oneshot::channel();
    let control = Arc::new(LocalTaskControl::default());
    let command = SpawnCommand {
        pending: Some(PendingTask {
            factory,
            completion: Completion {
                sender: Some(sender),
                control: control.clone(),
            },
        }),
    };
    (
        Box::new(command),
        ManagedTask::from_channel(id, receiver, control),
    )
}

struct SpawnCommand<F, T> {
    pending: Option<PendingTask<F, T>>,
}

struct PendingTask<F, T> {
    factory: F,
    completion: Completion<T>,
}
impl<F, Fut, T> Command for SpawnCommand<F, T>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = Result<T>> + Unpin + 'static,
    T: Send + 'static,
{
    fn run(mut self: Box<Self>) {
        let PendingTask {
            factory,
            mut completion,
        } = self
            .pending
            .take()
            .expect("run consumes the command exactly once");
        let future = match catch_unwind(AssertUnwindSafe(factory)) {
            Ok(future) => future,
            Err(error) => {
                completion.finish(Err(panic_error(error)));
                return;
            }
        };
        let control = completion.control.clone();
        let task = LocalTask {
            future: Some(future),
            completion,
        };
        let cancelled = control.state().cancelled;
        if cancelled {
            drop(task);
        } else {
            let handle = tokio::task::spawn_local(task);
            // abort() may have raced with creation of the local task.
            control.bind(handle.abort_handle());
        }
    }
}
impl<F, T> Drop for SpawnCommand<F, T> {
    fn drop(&mut self) {
        if let Some(PendingTask {
            factory,
            mut completion,
        }) = self.pending.take()
        {
            // The receiver drains commands on its owning EventLoop, including
            // commands which were accepted but never dispatched.
            let dropped = catch_unwind(AssertUnwindSafe(|| drop(factory)));
            completion.finish(Err(match dropped {
                Ok(()) => VertxError::TaskCancelled,
                Err(error) => panic_error(error),
            }));
        }
    }
}
