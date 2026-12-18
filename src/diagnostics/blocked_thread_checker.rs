use super::{Diagnostics, panic_error, thread_entry};
use crate::context::{ThreadIdentity, enter_thread};
use crate::{Result, VertxError};
use std::sync::{Arc, mpsc};
use std::thread::{Builder, JoinHandle};
use std::time::Instant;

// Dropping the only sender also stops the checker if shutdown cannot join it.
pub(crate) struct BlockedThreadChecker {
    stop: mpsc::Sender<()>,
    thread: JoinHandle<()>,
}

impl BlockedThreadChecker {
    pub(crate) fn start(diagnostics: &Arc<Diagnostics>) -> Result<Option<Self>> {
        let Some(interval) = diagnostics
            .options
            .blocked_thread_check_interval()
            .filter(|_| diagnostics.options.enabled())
        else {
            return Ok(None);
        };
        let (stop, stopped) = mpsc::channel();
        let diagnostics = diagnostics.clone();
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        let thread = Builder::new()
            .name("vertx-rs-blocked-thread-checker".into())
            .spawn(thread_entry(move || {
                let _identity =
                    enter_thread(ThreadIdentity::BlockedThreadChecker(diagnostics.instance));
                tracing::dispatcher::with_default(&dispatch, || {
                    while let Err(mpsc::RecvTimeoutError::Timeout) = stopped.recv_timeout(interval)
                    {
                        report_blocked_threads(&diagnostics);
                    }
                });
                drop(dispatch);
            }))
            .map_err(|error| {
                VertxError::other(format!("failed to start blocked thread checker: {error}"))
            })?;
        Ok(Some(Self { stop, thread }))
    }

    pub(crate) fn stop_and_join(self) -> Result<()> {
        drop(self.stop);
        self.thread.join().map_err(panic_error)
    }
}

fn report_blocked_threads(diagnostics: &Diagnostics) {
    let mut blocked = Vec::new();
    let now = Instant::now();
    for shard in &diagnostics.threads {
        let Ok(mut threads) = shard.0.lock() else {
            continue;
        };
        blocked.extend(threads.values_mut().filter_map(|operation| {
            let elapsed = now.saturating_duration_since(operation.snapshot.started_at);
            if operation.warned || elapsed < operation.threshold {
                return None;
            }
            operation.warned = true;
            Some((operation.snapshot.clone(), elapsed, operation.threshold))
        }));
    }
    for (thread, elapsed, threshold) in blocked {
        tracing::warn!(
            instance_id = diagnostics.instance, context_id = %thread.context_id,
            task_id = %thread.task_id, thread_id = ?thread.thread_id,
            event_loop_id = ?thread.event_loop_id, operation = thread.operation.as_str(),
            synchronous_elapsed = ?elapsed, threshold = ?threshold,
            "slow synchronous operation still running"
        );
    }
}
