mod scheduler;
mod task;

use crate::diagnostics::{catch_panic, panic_error, thread_entry};
use crate::error::retain_failure;
use crate::{ContextId, ManagedTask, Result, TaskId, VertxError};
use scheduler::Scheduler;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;
use task::Task;
use tokio::runtime::Handle;
use tokio::sync::{Notify, oneshot};

pub(crate) struct WorkerPool {
    scheduler: Arc<Scheduler>,
    handles: Mutex<Vec<JoinHandle<()>>>,
    threads: usize,
    exited: Arc<Notify>,
}

impl WorkerPool {
    pub fn new(threads: usize, instance: u64) -> Result<Self> {
        Self::with_thread_name(threads, instance, "vertx-rs-worker")
    }

    pub(crate) fn with_thread_name(threads: usize, instance: u64, name: &str) -> Result<Self> {
        assert!(threads > 0, "worker thread count must be > 0");
        let mut handles = Vec::new();
        handles.try_reserve_exact(threads).map_err(|error| {
            VertxError::InvalidOptions(format!("cannot reserve {threads} Worker slots: {error}"))
        })?;
        let scheduler = Arc::new(Scheduler::new(instance));
        let exited = Arc::new(Notify::new());
        for index in 0..threads {
            let worker = scheduler.clone();
            let exit = exited.clone();
            match std::thread::Builder::new()
                .name(name.into())
                .spawn(thread_entry(move || {
                    worker.run(index);
                    exit.notify_one();
                })) {
                Ok(handle) => handles.push(handle),
                Err(error) => return Err(rollback_startup(&scheduler, handles, name, error)),
            }
        }
        Ok(Self {
            scheduler,
            handles: Mutex::new(handles),
            threads,
            exited,
        })
    }

    pub(crate) fn thread_ids(&mut self) -> impl Iterator<Item = std::thread::ThreadId> + '_ {
        self.handles
            .get_mut()
            .expect("new Worker pool is still exclusively owned")
            .iter()
            .map(|handle| handle.thread().id())
    }

    pub fn threads(&self) -> usize {
        self.threads
    }

    pub fn spawn<F, T>(
        &self,
        id: TaskId,
        context_id: ContextId,
        driver: Handle,
        future: F,
    ) -> Result<ManagedTask<T>>
    where
        F: Future<Output = Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        let (task, receiver) = Task::new(id, context_id, driver, &self.scheduler, future);
        self.scheduler.submit(&task)?;
        Ok(task.handle(self.scheduler.instance, receiver))
    }

    pub(crate) fn submit_job(&self, job: impl FnOnce() + Send + 'static) -> Result<()> {
        self.scheduler.submit_blocking(job)
    }

    pub fn spawn_blocking<F, T>(&self, f: F) -> Result<oneshot::Receiver<Result<T>>>
    where
        F: FnOnce() -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let (sender, receiver) = oneshot::channel();
        self.scheduler.submit_blocking(move || {
            let output = catch_panic(f).flatten();
            let _ = sender.send(output);
        })?;
        Ok(receiver)
    }

    pub(crate) fn begin_stop(&self) {
        self.scheduler.close();
    }

    pub async fn shutdown(&self) -> Vec<VertxError> {
        self.begin_stop();
        self.wait_for_exit().await;
        self.join_threads()
    }

    // After requesting stop, join from outside the pool. A join can block
    // until the thread finishes running its thread-local destructors.
    pub(crate) fn join_threads(&self) -> Vec<VertxError> {
        let threads = std::mem::take(
            &mut *self
                .handles
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        let panics: Vec<_> = threads
            .into_iter()
            .filter_map(|handle| handle.join().err())
            .collect();
        panics
            .into_iter()
            .map(panic_error)
            .chain(
                self.handles
                    .is_poisoned()
                    .then_some(VertxError::LockPoisoned {
                        component: "worker_handles",
                    }),
            )
            .chain(
                self.scheduler
                    .is_poisoned()
                    .then_some(VertxError::LockPoisoned {
                        component: "worker_scheduler",
                    }),
            )
            .collect()
    }

    async fn wait_for_exit(&self) {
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

impl Drop for WorkerPool {
    fn drop(&mut self) {
        self.begin_stop();
    }
}

fn rollback_startup(
    scheduler: &Scheduler,
    handles: Vec<JoinHandle<()>>,
    name: &str,
    error: std::io::Error,
) -> VertxError {
    scheduler.close();
    let mut outcome = Err(VertxError::other(format!(
        "failed to start {name} thread: {error}"
    )));
    for handle in handles {
        if let Err(error) = handle.join() {
            retain_failure(&mut outcome, panic_error(error));
        }
    }
    outcome.expect_err("initialization failure retains its cause")
}

#[cfg(test)]
mod tests;
