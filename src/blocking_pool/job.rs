use super::{BlockingPool, PoolId};
use crate::context::{
    Context, ErrorPhase, ErrorSource, ThreadIdentity, enter_task, thread_identity,
};
use crate::diagnostics::{TaskRecord, TaskStage, ThreadOperation, catch_panic, log_drop_failure};
use crate::task::{TaskControl, TaskHandle};
use crate::{ContextId, ManagedTask, Result, TaskId, VertxError};
use std::cell::Cell;
use std::mem::DropGuard;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use tokio::sync::oneshot;
use tokio_util::task::task_tracker::TaskTrackerToken;

const QUEUED: u8 = 0;
const RUNNING: u8 = 1;
const CANCELLED: u8 = 2;
const FINISHED: u8 = 3;

thread_local! {
    // Sending a discarded result may run user Drop after leaving the logical
    // Context, while this thread still owns the ordered lane.
    static ACTIVE_LANE: Cell<Option<ContextId>> = const { Cell::new(None) };
}

struct Control {
    state: AtomicU8,
    instance: u64,
    pool: PoolId,
    lane: Option<ContextId>,
    single: bool,
}

impl TaskControl for Control {
    fn abort(&self) {
        let _ = self
            .state
            .compare_exchange(QUEUED, CANCELLED, Ordering::AcqRel, Ordering::Acquire);
    }

    fn is_finished(&self) -> bool {
        self.state.load(Ordering::Acquire) == FINISHED
    }

    fn would_deadlock(&self) -> bool {
        let Some(ThreadIdentity::Blocking { instance, pool, .. }) = thread_identity() else {
            return false;
        };
        instance == self.instance
            && pool == self.pool
            && !self.is_finished()
            && (self.single || (self.lane.is_some() && self.lane == ACTIVE_LANE.get()))
    }
}

pub(super) struct Job {
    pub lane: Option<ContextId>,
    pub record: TaskRecord,
    run: Box<dyn FnOnce(TaskRecord, Result<()>) + Send>,
}

impl Job {
    pub fn new<F, T>(
        pool: &BlockingPool,
        ctx: Context,
        cleanup: bool,
        f: F,
        slot: impl Drop + Send + 'static,
        token: TaskTrackerToken,
    ) -> (Self, TaskHandle<T>)
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let diag = ctx.diagnostics();
        let id = TaskId::next();
        let record = diag.task(
            id,
            ctx.id(),
            ctx.deployment_id(),
            TaskStage::BlockingOrderedWait,
        );
        let span = if diag.options.enabled() && diag.options.task_spans() {
            tracing::info_span!(
                "blocking_task",
                instance_id = diag.instance,
                deployment_id = ctx.deployment_id().as_ref().map(tracing::field::display),
                context_id = %ctx.id(),
                task_id = %id,
            )
        } else {
            tracing::Span::current()
        };
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        let lane = pool.options.ordered.then_some(ctx.id());
        let control = Arc::new(Control {
            state: AtomicU8::new(QUEUED),
            instance: diag.instance,
            pool: pool.id,
            lane,
            single: pool.options.threads == 1,
        });
        let (tx, rx) = oneshot::channel();
        let handle = ManagedTask::from_channel(id, rx, control.clone());
        let run = move |mut record: TaskRecord, dispatch_result: Result<()>| {
            let result = {
                let _dispatch = tracing::dispatcher::set_default(&dispatch);
                let _span = span.enter();
                let _ctx = ctx.enter();
                let _task = enter_task(id);
                record.start_blocking();
                let diag = ctx.diagnostics();
                let _operation = diag.operation(&record, ThreadOperation::Blocking);
                let result = catch_panic(|| {
                    if let Err(error) = dispatch_result {
                        drop(f);
                        return Err(error);
                    }
                    if (!cleanup && ctx.scope().cancel.is_cancelled())
                        || control
                            .state
                            .compare_exchange(QUEUED, RUNNING, Ordering::AcqRel, Ordering::Acquire)
                            .is_err()
                    {
                        drop(f);
                        Err(VertxError::TaskCancelled)
                    } else {
                        Ok(f())
                    }
                })
                .flatten();
                if let Err(e @ VertxError::Panic(_)) = &result {
                    ctx.report_error(e, ErrorSource::Blocking, ErrorPhase::Invoke)
                }
                record.result(&result, matches!(result, Err(VertxError::TaskCancelled)));
                drop(record);
                result
            };
            drop(slot);
            control.state.store(FINISHED, Ordering::Release);
            drop(token);
            let _ = tx.send(result);
        };
        (
            Self {
                lane,
                record,
                run: Box::new(run),
            },
            TaskHandle(handle),
        )
    }

    pub fn execute(self, status: Result<()>) {
        let _lane = self.lane.map(|id| {
            DropGuard::new(ACTIVE_LANE.replace(Some(id)), |previous| {
                ACTIVE_LANE.set(previous)
            })
        });
        if let Err(error) = catch_panic(|| (self.run)(self.record, status)) {
            log_drop_failure(error, "blocking result destructor panicked");
        }
    }
}
