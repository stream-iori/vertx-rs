use crate::{Result, VertxError};
use std::backtrace::Backtrace;
use std::cell::Cell;
use std::fmt;
use std::future::poll_fn;
use std::io::Write;
use std::panic::{self, AssertUnwindSafe, Location};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Once};
use std::task::Poll;

/// Source position and native stack captured together, before unwinding.
/// Display shows an excerpt. Use the backtrace field for the full stack.
#[derive(Debug)]
pub struct ErrorTrace {
    /// File, line and column of the panic or error conversion.
    pub location: String,
    /// Stack of the executing thread, independent of RUST_BACKTRACE.
    pub backtrace: Backtrace,
}

impl ErrorTrace {
    #[track_caller]
    pub(crate) fn capture() -> Arc<Self> {
        Arc::new(Self {
            location: Location::caller().to_string(),
            backtrace: Backtrace::force_capture(),
        })
    }
}

// Native stacks can include hundreds of frames with very long generic names.
// Prefer a short excerpt starting at the known source position. The std
// formatter varies by platform, so keep the top of the stack as a fallback.
impl fmt::Display for ErrorTrace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let stack = self.backtrace.to_string();
        let origin = stack
            .lines()
            .position(|line| line.ends_with(&self.location));
        let start = origin.unwrap_or(0).saturating_sub(1);
        let limit = if origin.is_some() { 12 } else { 40 };
        let mut lines = stack.lines().skip(start);
        for line in lines.by_ref().take(limit) {
            let end = line.floor_char_boundary(200);
            writeln!(
                f,
                "{}{}",
                &line[..end],
                if end < line.len() { "…" } else { "" }
            )?;
        }
        if lines.next().is_some() {
            f.write_str("   …")?;
        }
        Ok(())
    }
}

/// An application failure or panic. Clones share the original stack.
#[derive(Clone, Debug)]
pub struct Failure {
    /// Application text, potentially sensitive.
    pub message: String,
    /// Absent for panic payloads received without the original hook invocation.
    pub trace: Option<Arc<ErrorTrace>>,
}

impl Failure {
    fn from_panic(payload: Box<dyn std::any::Any + Send>, trace: Option<Arc<ErrorTrace>>) -> Self {
        let message = payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
            .unwrap_or_else(|| "non-string panic".into());
        Self { message, trace }
    }

    #[track_caller]
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            trace: Some(ErrorTrace::capture()),
        }
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)?;
        if let Some(trace) = &self.trace {
            write!(f, " at {}", trace.location)?;
        }
        Ok(())
    }
}

// Only an active synchronous boundary can receive a trace. Nested boundaries
// save the outer state, including a panic already unwinding through a Drop.
enum Capture {
    Inactive,
    Armed,
    Captured(Arc<ErrorTrace>),
}

thread_local! {
    static CAPTURE: Cell<Capture> = const { Cell::new(Capture::Inactive) };
}

static ABORT: AtomicBool = AtomicBool::new(false);

/// Prints the panic and stack to stderr and aborts the **entire process**.
/// Call once at application startup, before starting threads. Applies even
/// outside Vertx and inside catch_unwind. Skips prior hooks, destructors,
/// exception handlers and graceful shutdown. Returned errors are unaffected.
///
/// The default is to retain the existing hook and isolate managed panics
/// when compiled with unwinding. Replacing the hook later overrides this policy.
///
/// ```no_run
/// vertx_rs::diagnostics::enable_process_abort_on_panic();
/// let vertx = vertx_rs::Vertx::try_new()?;
/// # Ok::<_, vertx_rs::VertxError>(())
/// ```
pub fn enable_process_abort_on_panic() {
    install_panic_hook();
    ABORT.store(true, Ordering::Release);
}

pub(crate) fn install_panic_hook() {
    static INSTALL: Once = Once::new();
    // Rust forbids replacing a hook from a panicking thread.
    if std::thread::panicking() {
        return;
    }
    INSTALL.call_once(|| {
        let previous = panic::take_hook();
        panic::set_hook(Box::new(move |info| {
            if ABORT.load(Ordering::Acquire) {
                let mut stderr = std::io::stderr().lock();
                let _ = writeln!(
                    stderr,
                    "fatal panic on {}: {info}",
                    std::thread::current().name().unwrap_or("<unnamed>")
                );
                let _ = writeln!(stderr, "stack backtrace:\n{}", Backtrace::force_capture());
                let _ = stderr.flush();
                std::process::abort();
            }
            let _ = CAPTURE.try_with(|slot| {
                let state = slot.replace(Capture::Inactive);
                if matches!(state, Capture::Inactive) {
                    return;
                }
                let backtrace = Backtrace::force_capture();
                if cfg!(panic = "abort") {
                    let _ = writeln!(std::io::stderr(), "stack backtrace:\n{backtrace}");
                }
                if let Some(location) = info.location() {
                    slot.set(Capture::Captured(Arc::new(ErrorTrace {
                        location: location.to_string(),
                        backtrace,
                    })));
                }
            });
            previous(info);
        }));
    });
}

// resume_unwind skips the hook. Carry the captured failure through the
// executor's outer catch or thread join without replacing the original site.
struct Resumed(VertxError);

pub(crate) fn resume_panic(error: VertxError) -> ! {
    panic::resume_unwind(Box::new(Resumed(error)))
}

// Preserve the unwind status of failed executor threads. A damaged scheduler
// must exit, and its joiner needs the trace from this thread.
pub(crate) fn thread_entry(run: impl FnOnce()) -> impl FnOnce() {
    move || {
        if let Err(error) = catch_panic(run) {
            resume_panic(error);
        }
    }
}

pub(crate) fn panic_error(payload: Box<dyn std::any::Any + Send>) -> VertxError {
    // An external task may provide just the payload. Don't capture the joiner's stack.
    match payload.downcast::<Resumed>() {
        Ok(resumed) => resumed.0,
        Err(payload) => VertxError::Panic(Failure::from_panic(payload, None)),
    }
}

pub(crate) fn catch_panic<T>(run: impl FnOnce() -> T) -> Result<T> {
    let outer = CAPTURE.replace(Capture::Armed);
    let outcome = panic::catch_unwind(AssertUnwindSafe(run));
    let captured = CAPTURE.replace(outer);
    outcome.map_err(|payload| match captured {
        Capture::Captured(trace) => VertxError::Panic(Failure::from_panic(payload, Some(trace))),
        _ => panic_error(payload),
    })
}

pub(crate) async fn catch_future<T>(future: impl Future<Output = Result<T>>) -> Result<T> {
    let mut future = std::pin::pin!(future);
    poll_fn(|cx| match catch_panic(|| future.as_mut().poll(cx)) {
        Ok(poll) => poll,
        Err(error) => Poll::Ready(Err(error)),
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nested_capture_keeps_the_outer_panic_and_does_not_leak_between_calls() {
        install_panic_hook();
        struct Cleanup;
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = catch_panic(|| panic!("cleanup"));
            }
        }
        let line = line!() + 3;
        let error = catch_panic(|| {
            let _cleanup = Cleanup;
            panic!("outer");
        })
        .unwrap_err();
        assert!(
            error
                .trace()
                .unwrap()
                .location
                .starts_with(&format!("{}:{line}:", file!()))
        );

        // A later resume without a hook must not inherit either location.
        let resumed = catch_panic(|| panic::resume_unwind(Box::new("external"))).unwrap_err();
        assert!(resumed.trace().is_none());
    }

    #[test]
    fn executor_join_preserves_the_original_thread_trace() {
        install_panic_hook();
        let thread = std::thread::spawn(thread_entry(|| panic!("executor failed")));
        let error = panic_error(thread.join().unwrap_err());
        assert!(error.trace().unwrap().location.starts_with(file!()));
    }
}
