pub(crate) mod affinity;
mod task;
mod thread;

use self::affinity::AffinityPlan;
use self::thread::EventLoop;
use crate::context::{Context, ThreadIdentity, thread_identity};
use crate::diagnostics::{BlockedThreadChecker, EventLoopAffinity, panic_error};
use crate::error::retain_failure;
use crate::{ManagedTask, Result, TaskId, VertxError};
use std::future::Future;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::sync::watch;

/// Identifies one fixed-thread EventLoop within its Vertx instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EventLoopId(pub(crate) usize);
impl std::fmt::Display for EventLoopId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "el#{}", self.0)
    }
}

pub(crate) struct EventLoopPool {
    loops: Vec<EventLoop>,
    pub(crate) affinities: Arc<[EventLoopAffinity]>,
    handles: Mutex<Vec<JoinHandle<()>>>,
    instance: u64,
    rr: AtomicUsize,
}

impl EventLoopPool {
    pub fn new(size: usize, instance: u64, affinity: AffinityPlan) -> Result<Self> {
        Self::with_runtime_factory(size, instance, affinity, |_| {
            Builder::new_current_thread().enable_all().build()
        })
    }

    pub(crate) fn with_runtime_factory<F>(
        size: usize,
        instance: u64,
        affinity: AffinityPlan,
        runtime_factory: F,
    ) -> Result<Self>
    where
        F: Fn(usize) -> std::io::Result<Runtime> + Send + Sync + 'static,
    {
        assert!(size > 0, "event loop pool size must be > 0");
        let reserve_error = |error| {
            VertxError::InvalidOptions(format!("cannot reserve {size} EventLoop slots: {error}"))
        };
        let mut loops = Vec::new();
        loops.try_reserve_exact(size).map_err(reserve_error)?;
        let mut handles = Vec::new();
        handles.try_reserve_exact(size).map_err(reserve_error)?;
        let mut affinities = Vec::new();
        affinities.try_reserve_exact(size).map_err(reserve_error)?;
        let runtime_factory = Arc::new(runtime_factory);
        let mut pool = Self {
            loops,
            affinities: Arc::default(),
            handles: Mutex::new(handles),
            instance,
            rr: AtomicUsize::new(0),
        };
        for index in 0..size {
            let factory = runtime_factory.clone();
            let id = EventLoopId(index);
            let started = EventLoop::start(
                instance,
                id,
                affinity.target(index),
                move || factory(index),
                pool.handles
                    .get_mut()
                    .expect("new EventLoop pool is still exclusively owned"),
            );
            match started {
                Ok((event_loop, error)) => {
                    affinities.push(affinity.outcome(instance, id, event_loop.thread, error));
                    pool.loops.push(event_loop);
                }
                Err(error) => {
                    let cause =
                        VertxError::other(format!("failed to initialize event loops: {error}"));
                    return Err(pool.rollback_initialization(cause));
                }
            }
        }
        pool.affinities = affinities.into();
        Ok(pool)
    }

    pub(crate) fn rollback_initialization(&self, cause: VertxError) -> VertxError {
        let mut outcome = Err(cause);
        for error in self.shutdown_initialization() {
            retain_failure(&mut outcome, error);
        }
        outcome.expect_err("initialization rollback always retains the original error")
    }

    // Only for construction rollback: no business tasks have been admitted.
    // Join synchronously so a failed build never leaves startup threads behind.
    fn shutdown_initialization(&self) -> Vec<VertxError> {
        self.begin_stop();
        let mut errors = Vec::new();
        for handle in self.take_handles(&mut errors) {
            if let Err(error) = handle.join() {
                errors.push(panic_error(error));
            }
        }
        errors
    }

    fn take_handles(&self, errors: &mut Vec<VertxError>) -> Vec<std::thread::JoinHandle<()>> {
        if self
            .loops
            .iter()
            .any(|event_loop| event_loop.admission.is_poisoned())
        {
            errors.push(VertxError::LockPoisoned {
                component: "event_loop_admission",
            });
        }
        let mut handles = self.handles.lock().unwrap_or_else(|error| {
            errors.push(VertxError::LockPoisoned {
                component: "event_loop_handles",
            });
            error.into_inner()
        });
        std::mem::take(&mut *handles)
    }

    pub fn driver(&self, id: EventLoopId) -> Handle {
        self.loops[id.0].driver.clone()
    }

    pub fn size(&self) -> usize {
        self.loops.len()
    }

    pub fn pick(&self) -> EventLoopId {
        EventLoopId(self.rr.fetch_add(1, Ordering::Relaxed) % self.size())
    }

    pub fn check_thread(&self, id: EventLoopId) -> bool {
        thread_identity() == Some(ThreadIdentity::EventLoop(self.instance, id))
            && self.loops[id.0].thread == std::thread::current().id()
    }

    pub fn owns_current_thread(&self) -> bool {
        self.current_thread_loop().is_some()
    }

    fn current_thread_loop(&self) -> Option<EventLoopId> {
        match thread_identity() {
            Some(ThreadIdentity::EventLoop(_, id)) if self.check_thread(id) => Some(id),
            _ => None,
        }
    }

    pub fn spawn_pinned<F, Fut, T>(
        &self,
        loop_id: EventLoopId,
        task_id: TaskId,
        factory: F,
    ) -> Result<ManagedTask<T>>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + 'static,
        T: Send + 'static,
    {
        let trace = crate::task::TraceScope {
            dispatch: tracing::dispatcher::get_default(Clone::clone),
            span: tracing::Span::current(),
        };
        let factory = move || {
            let future = trace.in_scope(factory);
            crate::task::TracedFuture::new(future, trace)
        };
        let admission =
            self.loops[loop_id.0]
                .admission
                .lock()
                .map_err(|_| VertxError::LockPoisoned {
                    component: "event_loop_admission",
                })?;
        let sender = admission.as_ref().ok_or(VertxError::VertxClosed)?;
        if self.check_thread(loop_id) && Context::with_current(|current| current.is_some()) {
            // Defer the factory as well: user code never executes inline.
            drop(admission);
            return Ok(ManagedTask::from_tokio(
                task_id,
                tokio::task::spawn_local(async move { factory().await }),
            ));
        }
        let (command, handle) = task::spawn_command(task_id, factory);
        let sent = sender.send(command);
        drop(admission);
        sent.map_err(|_| VertxError::VertxClosed)?;
        Ok(handle)
    }

    pub(crate) fn begin_stop(&self) {
        for event_loop in &self.loops {
            event_loop.begin_stop();
        }
    }
    // A temporary reaper can join the coordinating EventLoop without self-wait.
    // The checker keeps sampling until all EventLoops have exited.
    pub fn finish_shutdown(
        &self,
        mut errors: Vec<VertxError>,
        result: watch::Sender<Option<Result<()>>>,
        checker: Option<BlockedThreadChecker>,
    ) {
        self.begin_stop();
        let handles = self.take_handles(&mut errors);
        let failed_result = result.clone();
        let mut failed_errors = errors.clone();
        if let Err(error) = std::thread::Builder::new()
            .name("vertx-rs-close".into())
            .spawn(move || {
                for handle in handles {
                    if let Err(error) = handle.join() {
                        errors.push(panic_error(error));
                    }
                }
                if let Some(checker) = checker
                    && let Err(error) = checker.stop_and_join()
                {
                    errors.push(error);
                }
                result.send_replace(Some(if errors.is_empty() {
                    Ok(())
                } else {
                    Err(VertxError::CleanupFailed(errors))
                }));
            })
        {
            failed_errors.push(VertxError::other(format!(
                "failed to start EventLoop reaper: {error}"
            )));
            failed_result.send_replace(Some(Err(VertxError::CleanupFailed(failed_errors))));
        }
    }
}

impl Drop for EventLoopPool {
    fn drop(&mut self) {
        self.begin_stop();
    }
}

#[cfg(test)]
mod tests;
