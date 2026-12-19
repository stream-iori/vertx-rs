mod scheduler;
mod task;

use crate::thread_group::ThreadGroup;
use crate::{ContextId, ManagedTask, Result, TaskId, VertxError};
use scheduler::Scheduler;
use std::future::Future;
use std::sync::Arc;
use task::Task;
use tokio::runtime::Handle;

pub(crate) struct WorkerPool {
    scheduler: Arc<Scheduler>,
    group: ThreadGroup,
}

impl WorkerPool {
    pub fn new(threads: usize, instance: u64) -> Result<Self> {
        let scheduler = Arc::new(Scheduler::new(instance));
        let worker = scheduler.clone();
        let group = ThreadGroup::start(
            "vertx-rs-worker",
            threads,
            move |index| worker.run(index),
            || scheduler.close(),
        )?;
        Ok(Self { scheduler, group })
    }

    pub(crate) fn thread_ids(&mut self) -> impl Iterator<Item = std::thread::ThreadId> + '_ {
        self.group.thread_ids()
    }

    pub fn threads(&self) -> usize {
        self.group.count()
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
        Ok(task.handle(receiver))
    }

    pub(crate) fn begin_stop(&self) {
        self.scheduler.close();
    }

    pub async fn shutdown(&self) -> Vec<VertxError> {
        self.begin_stop();
        self.group.wait_for_exit().await;
        self.join_threads()
    }

    pub(crate) fn join_threads(&self) -> Vec<VertxError> {
        let mut errors = self.group.join();
        if self.scheduler.is_poisoned() {
            errors.push(VertxError::LockPoisoned {
                component: "worker_scheduler",
            });
        }
        errors
    }
}

impl Drop for WorkerPool {
    fn drop(&mut self) {
        self.begin_stop();
    }
}

#[cfg(test)]
mod tests;
