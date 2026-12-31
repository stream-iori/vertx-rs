use super::{Context, ErrorSource};
use crate::task::TaskHandle;
use crate::{ManagedTask, Result, TaskId};
use std::future::Future;

impl Context {
    pub(crate) fn submit<F>(&self, future: F) -> Result<TaskHandle<F::Output>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.spawn(async move { Ok(future.await) }).map(TaskHandle)
    }

    pub(crate) fn spawn_local<F, T>(&self, future: F) -> Result<ManagedTask<T>>
    where
        F: Future<Output = Result<T>> + 'static,
        T: 'static,
    {
        self.spawn_local_with_id(TaskId::next(), ErrorSource::Task, future)
    }

    pub(crate) fn spawn_local_with_id<F, T>(
        &self,
        id: TaskId,
        source: ErrorSource,
        future: F,
    ) -> Result<ManagedTask<T>>
    where
        F: Future<Output = Result<T>> + 'static,
        T: 'static,
    {
        self.check_current()?;
        self.spawn_on_loop(id, source, future)
    }

    // A ContextHandle can target another Context on the same loop.
    // Only the local API requires the caller to own the target Context.
    fn spawn_on_loop<F, T>(
        &self,
        id: TaskId,
        source: ErrorSource,
        future: F,
    ) -> Result<ManagedTask<T>>
    where
        F: Future<Output = Result<T>> + 'static,
        T: 'static,
    {
        let registration = self.scope().register_task(id)?;
        let mut frame = self.frame(id);
        frame.source = source;
        let task = self.clone().track_future(frame, registration, future);
        let handle = ManagedTask::from_tokio(id, tokio::task::spawn_local(task));
        self.scope().attach_task(id, handle.abort_handle());
        Ok(handle)
    }

    pub(crate) fn spawn<F, T>(&self, future: F) -> Result<ManagedTask<T>>
    where
        F: Future<Output = Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        if !(self.is_on_event_loop() && Self::with_current(|current| current.is_some())) {
            return self.spawn_pinned(move || future);
        }
        self.spawn_on_loop(TaskId::next(), ErrorSource::Task, future)
    }

    pub(crate) fn spawn_pinned<F, Fut, T>(&self, factory: F) -> Result<ManagedTask<T>>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + 'static,
        T: Send + 'static,
    {
        let loop_id = self.event_loop_id();
        let id = TaskId::next();
        let registration = self.scope().register_task(id)?;
        let frame = self.frame(id);
        let ctx = self.clone();
        let handle = self
            .data
            .executors
            .event_loops
            .spawn_pinned(loop_id, id, move || {
                ctx.track_future(frame, registration, factory())
            })?;
        self.scope().attach_task(id, handle.abort_handle());
        Ok(handle)
    }
}
