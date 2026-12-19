//! Fixed OS threads shared by the two executors' lifecycle code.
//! Each executor owns its queue, stop signal and scheduling policy.
use crate::diagnostics::{panic_error, thread_entry};
use crate::error::retain_failure;
use crate::{Result, VertxError};
use std::sync::{Arc, Mutex};
use std::thread::{JoinHandle, ThreadId};
use std::time::Duration;
use tokio::sync::Notify;

pub(crate) struct ThreadGroup {
    handles: Mutex<Vec<JoinHandle<()>>>,
    count: usize,
    exited: Arc<Notify>,
}

impl ThreadGroup {
    pub fn start(
        name: &str,
        count: usize,
        run: impl FnOnce(usize) + Clone + Send + 'static,
        stop: impl FnOnce(),
    ) -> Result<Self> {
        assert!(count > 0, "thread count must be positive");
        let mut handles = Vec::new();
        handles.try_reserve_exact(count).map_err(|error| {
            VertxError::InvalidOptions(format!("cannot reserve {count} slots for {name}: {error}"))
        })?;
        let exited = Arc::new(Notify::new());
        for index in 0..count {
            let run = run.clone();
            let exit = exited.clone();
            let started = std::thread::Builder::new()
                .name(name.into())
                .spawn(thread_entry(move || {
                    run(index);
                    exit.notify_one();
                }));
            match started {
                Ok(handle) => handles.push(handle),
                Err(error) => {
                    stop();
                    let mut outcome = Err(VertxError::other(format!(
                        "failed to start {name} thread: {error}"
                    )));
                    for handle in handles {
                        if let Err(error) = handle.join() {
                            retain_failure(&mut outcome, panic_error(error));
                        }
                    }
                    return Err(outcome.expect_err("initialization failure retains its cause"));
                }
            }
        }
        Ok(Self {
            handles: Mutex::new(handles),
            count,
            exited,
        })
    }

    pub fn count(&self) -> usize {
        self.count
    }

    pub fn thread_ids(&mut self) -> impl Iterator<Item = ThreadId> + '_ {
        self.handles
            .get_mut()
            .expect("new thread group is still exclusively owned")
            .iter()
            .map(|handle| handle.thread().id())
    }

    // Join from outside the pool. A thread may still be running TLS destructors.
    pub fn join(&self) -> Vec<VertxError> {
        let threads = std::mem::take(
            &mut *self
                .handles
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        let mut errors = Vec::new();
        for handle in threads {
            if let Err(error) = handle.join() {
                errors.push(panic_error(error));
            }
        }
        if self.handles.is_poisoned() {
            errors.push(VertxError::LockPoisoned {
                component: "thread_handles",
            });
        }
        errors
    }

    // Fallback when the external join thread cannot be started.
    pub async fn wait_for_exit(&self) {
        loop {
            let notified = self.exited.notified();
            if self
                .handles
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .all(JoinHandle::is_finished)
            {
                return;
            }
            tokio::select! {
                _ = notified => {},
                _ = tokio::time::sleep(Duration::from_millis(1)) => {},
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn join_retains_thread_failures() {
        let group = ThreadGroup::start("join-failure", 1, |_| panic!("worker join failure"), || {})
            .unwrap();
        assert!(
            matches!(&group.join()[..], [VertxError::Panic(s)] if s.message == "worker join failure")
        );
        assert_eq!(group.handles.lock().unwrap().len(), 0);
    }
}
