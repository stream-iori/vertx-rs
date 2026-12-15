use super::{Context, current_task_id};
use crate::deployment::service::CriticalTaskRegistration;
use crate::deployment::{ServiceExitReason as Reason, ServiceReady};
use crate::task::{AbortHandle, TaskControl};
use crate::{EventLoopContext, ManagedTask, Result, TaskId, VertxError, WorkerContext};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use tokio::sync::oneshot;

// The actual task owns the completion path. No observer task can be
// cancelled independently or race the user's destructor.
pub(super) struct Critical {
    member: CriticalTaskRegistration,
    outcome: OnceLock<Reason>,
    aborted: AtomicBool,
}

struct CriticalAbort {
    task: AbortHandle,
    critical: std::sync::Weak<Critical>,
}

impl TaskControl for CriticalAbort {
    fn abort(&self) {
        if let Some(critical) = self.critical.upgrade() {
            critical.aborted.store(true, Ordering::Release);
        }
        self.task.abort();
    }

    fn is_finished(&self) -> bool {
        self.task.is_finished()
    }
}

impl Critical {
    fn report(&self, ctx: &Context, reason: Reason) {
        let scope = ctx.scope();
        if self.member.record(reason) {
            scope.begin_stop();
        }
    }

    pub(super) fn failed(&self, error: &VertxError) {
        let reason = match error {
            VertxError::Panic(message) => Reason::Panicked(message.clone()),
            _ => Reason::ExecutorFailed,
        };
        let _ = self.outcome.set(reason);
    }

    pub(super) fn finish(&self, ctx: &Context) {
        let reason = self.outcome.get().cloned().unwrap_or_else(|| {
            if ctx.scope().cancel.is_cancelled() || ctx.scope().instance_admission_closed() {
                Reason::Stopped
            } else if self.aborted.load(Ordering::Acquire) {
                Reason::Cancelled
            } else {
                Reason::ExecutorFailed
            }
        });
        self.report(ctx, reason);
    }

    async fn run<F, Fut>(&self, ctx: &Context, start: F)
    where
        F: FnOnce(ServiceReady) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let (signal, mut ready) = oneshot::channel();
        let mut task = std::pin::pin!(start(ServiceReady(signal)));
        let mut waiting = true;
        let reason = loop {
            // Poll the task before interpreting a dropped readiness sender.
            // A task returning Err or unwinding also drops that sender.
            tokio::select! {
                biased;
                _ = ctx.scope().cancel.cancelled() => return,
                result = &mut task => break match result {
                    Ok(()) => Reason::UnexpectedReturn,
                    Err(error) => Reason::Failed(error),
                },
                result = &mut ready, if waiting => {
                    waiting = false;
                    if result.is_ok() {
                        self.member.ready();
                    } else {
                        self.report(ctx, Reason::ReadinessAbandoned);
                    }
                }
            }
        };
        let _ = self.outcome.set(reason);
    }
}

impl Context {
    fn critical_task<F, Fut>(
        &self,
        id: TaskId,
        name: Arc<str>,
        start: F,
    ) -> Result<(
        Arc<Critical>,
        impl Future<Output = Result<()>> + use<F, Fut>,
    )>
    where
        F: FnOnce(ServiceReady) -> Fut + 'static,
        Fut: Future<Output = Result<()>> + 'static,
    {
        self.check_current()?;
        let deployment = self.deployment().ok_or(VertxError::ContextMismatch)?;
        let driver = self.deployment_scope().start_task.get();
        if driver.is_none() || driver.copied() != current_task_id() {
            return Err(VertxError::ContextMismatch);
        }
        if name.trim().is_empty() {
            return Err(VertxError::InvalidOptions(
                "critical task name is empty".into(),
            ));
        }
        let mut frame = self.frame(id);
        let (registration, member) =
            self.scope()
                .register_critical(id, &deployment, self.id(), name)?;
        let critical = Arc::new(Critical {
            member,
            outcome: OnceLock::new(),
            aborted: AtomicBool::new(false),
        });
        frame.critical = Some(critical.clone());
        let runner = critical.clone();
        let ctx = self.clone();
        let task = self.clone().track_future(frame, registration, async move {
            runner.run(&ctx, start).await;
            Ok(())
        });
        Ok((critical, task))
    }

    fn attach_critical(&self, task: ManagedTask<()>, critical: Arc<Critical>) -> AbortHandle {
        let handle = task.abort_handle();
        self.scope().attach_task(task.id(), handle.clone());
        AbortHandle::managed(Arc::new(CriticalAbort {
            task: handle,
            critical: Arc::downgrade(&critical),
        }))
    }
}

impl EventLoopContext {
    /// Starts a local critical task during deployment start. The supplied signal
    /// must be marked ready once initialized. Shutdown cancels the loop.
    /// Dropping the abort handle leaves the task supervised by the deployment.
    /// Calls outside this deployment's start return ContextMismatch.
    pub fn spawn_critical<F, Fut>(&self, name: impl Into<Arc<str>>, start: F) -> Result<AbortHandle>
    where
        F: FnOnce(ServiceReady) -> Fut + 'static,
        Fut: Future<Output = Result<()>> + 'static,
    {
        let id = TaskId::next();
        let (critical, task) = self.ctx.critical_task(id, name.into(), start)?;
        let task = ManagedTask::from_tokio(id, tokio::task::spawn_local(task));
        Ok(self.ctx.attach_critical(task, critical))
    }
}

impl WorkerContext {
    /// Starts a Send critical task during deployment start. Readiness, shutdown
    /// and cancellation follow [`EventLoopContext::spawn_critical`].
    pub fn spawn_critical<F, Fut>(&self, name: impl Into<Arc<str>>, start: F) -> Result<AbortHandle>
    where
        F: FnOnce(ServiceReady) -> Fut + Send + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let id = TaskId::next();
        let (critical, task) = self.ctx.critical_task(id, name.into(), start)?;
        let task = self.ctx.spawn_worker(id, task)?;
        Ok(self.ctx.attach_critical(task, critical))
    }
}
