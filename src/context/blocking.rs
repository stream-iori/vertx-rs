use super::Context;
use crate::diagnostics::{TaskRecord, TaskStage, ThreadOperation, lifecycle_log};
use crate::error::panic_error;
use crate::{ContextId, Result, TaskId, VertxError};
use std::cell::Cell;
use std::mem::DropGuard;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Instant;
use tokio::sync::OwnedMutexGuard;
use tokio_util::task::task_tracker::TaskTrackerToken;

#[derive(Clone, Copy)]
struct BlockingExecution {
    instance: u64,
    ordered_context: Option<ContextId>,
}

thread_local! {
    static ACTIVE_BLOCKING: Cell<Option<BlockingExecution>> = const { Cell::new(None) };
}

impl Context {
    fn check_stop_callback(&self) -> Result<()> {
        if Self::with_current(|current| {
            current.is_some_and(|ctx| ctx.stop_order.is_some() && ctx.same(self))
        }) {
            Ok(())
        } else {
            Err(self.scope().terminated())
        }
    }

    async fn wait_blocking_order(
        &self,
        record: TaskRecord,
    ) -> Result<(TaskRecord, OwnedMutexGuard<()>)> {
        let lock = self
            .stop_order
            .as_ref()
            .unwrap_or(&self.data.blocking_order_lock);
        if let Ok(guard) = lock.clone().try_lock_owned() {
            return Ok((record, guard));
        }

        // Shutdown can retire the diagnostic record even if the caller never
        // polls this future again. Only submitted jobs hold a tracker token.
        let cleanup = self.stop_order.is_some();
        let scope = self.scope();
        let id = record.id;
        scope.register_blocking_wait(record, cleanup)?;
        let pending = DropGuard::new(id, |id| drop(scope.take_blocking_wait(id)));
        let guard = tokio::select! { biased;
            _ = scope.cancel.cancelled(), if !cleanup => return Err(scope.terminated()),
            guard = lock.clone().lock_owned() => guard,
        };
        let record = scope
            .take_blocking_wait(DropGuard::dismiss(pending))
            .ok_or_else(|| scope.terminated())?;
        Ok((record, guard))
    }

    /// Runs a Send closure on the shared Worker pool, optionally FIFO per source Context.
    /// The logical Context is retained. Queued work is skipped after cancellation;
    /// started work finishes even if the waiter is dropped. Cleanup blocking is
    /// admitted only during the actual stop callback.
    pub(crate) async fn execute_blocking<F, R>(&self, f: F, ordered: bool) -> Result<R>
    where
        F: FnOnce() -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        if ACTIVE_BLOCKING.get().is_some_and(|active| {
            (active.instance == self.diagnostics().instance
                && self.data.executors.workers.threads() == 1)
                || (ordered && active.ordered_context == Some(self.id()))
        }) {
            return Err(VertxError::WouldDeadlock);
        }
        let (mut task, order) = BlockingTask::prepare(self, ordered).await?;
        task.record.stage(TaskStage::BlockingQueued);
        let queued_at = Instant::now();
        let result = self
            .data
            .executors
            .workers
            .spawn_blocking(move || task.run(f, order, queued_at))?;
        result
            .await
            .map_err(|_| VertxError::Join("blocking result channel closed".into()))?
    }
}

struct BlockingTask {
    ctx: Context,
    record: TaskRecord,
    dispatch: tracing::Dispatch,
    span: tracing::Span,
    scope_token: TaskTrackerToken,
}

impl BlockingTask {
    async fn prepare(ctx: &Context, ordered: bool) -> Result<(Self, Option<OwnedMutexGuard<()>>)> {
        let cleanup = ctx.stop_order.is_some();
        if cleanup {
            ctx.check_stop_callback()?;
        } else {
            ctx.ensure_accepting_work()?;
        }
        let diagnostics = ctx.diagnostics();
        let record = diagnostics.task(
            TaskId::next(),
            ctx.id(),
            ctx.deployment_id(),
            TaskStage::BlockingOrderedWait,
        );
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        let span = if diagnostics.options.enabled {
            tracing::info_span!(
                "blocking_task", instance_id = diagnostics.instance,
                deployment_id = ctx.deployment_id().as_ref().map(tracing::field::display), context_id = %ctx.id(), task_id = %record.id
            )
        } else {
            tracing::Span::none()
        };
        let started = Instant::now();
        let (record, order) = if ordered {
            let (record, guard) = ctx.wait_blocking_order(record).await?;
            (record, Some(guard))
        } else {
            (record, None)
        };
        if diagnostics.options.enabled {
            lifecycle_log(
                || tracing::debug!(task_id = %record.id, ordered, ordered_wait = ?started.elapsed(), "blocking order admitted"),
            );
        }
        // Recheck after waiting, including a future moved outside stop.
        if cleanup {
            ctx.check_stop_callback()?;
        }
        let scope_token = ctx.scope().admit_blocking(cleanup)?;
        Ok((
            Self {
                ctx: ctx.clone(),
                record,
                dispatch,
                span,
                scope_token,
            },
            order,
        ))
    }

    fn run<R>(
        self,
        f: impl FnOnce() -> Result<R>,
        order: Option<OwnedMutexGuard<()>>,
        queued_at: Instant,
    ) -> Result<R> {
        let Self {
            ctx,
            mut record,
            dispatch,
            span,
            scope_token,
        } = self;
        let _dispatch = tracing::dispatcher::set_default(&dispatch);
        let _span = span.enter();
        let diagnostics = ctx.diagnostics();
        if diagnostics.options.enabled {
            lifecycle_log(
                || tracing::debug!(task_id = %record.id, worker_queue_wait = ?queued_at.elapsed(), "blocking dequeued"),
            );
        }
        record.stage(TaskStage::BlockingRunning);
        let operation = diagnostics.operation(
            &record,
            None,
            ThreadOperation::Blocking,
            diagnostics.options.blocking_threshold,
        );

        // Keep tracking and FIFO ownership until the closure and diagnostics are finished.
        let previous = ACTIVE_BLOCKING.replace(Some(BlockingExecution {
            instance: diagnostics.instance,
            ordered_context: order.is_some().then_some(ctx.id()),
        }));
        let _blocking = DropGuard::new(previous, |previous| ACTIVE_BLOCKING.set(previous));
        let _tracking_and_order = (scope_token, order);
        let mut blocking_context = ctx.clone();
        blocking_context.stop_order = None;
        let _context = blocking_context.enter();
        let result = call_blocking(&ctx, f);
        let cancelled = result
            .as_ref()
            .is_err_and(|error| ctx.is_expected_cancellation(error));
        record.result(&result, cancelled);
        drop(operation);
        drop(record);
        result
    }
}

fn call_blocking<R>(ctx: &Context, f: impl FnOnce() -> Result<R>) -> Result<R> {
    catch_unwind(AssertUnwindSafe(|| {
        if ctx.stop_order.is_none() && ctx.scope().cancel.is_cancelled() {
            // Drop skipped work under the same Context and panic boundary.
            drop(f);
            Err(ctx.scope().terminated())
        } else {
            f()
        }
    }))
    .unwrap_or_else(|error| Err(panic_error(error)))
}
