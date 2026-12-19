//! Blocking jobs share Worker threads. Only the head of each ordered lane
//! reaches the pool. Neither admission nor ordering needs a helper task.
use super::{Context, ContextHandle, ErrorPhase, ErrorSource};
use crate::diagnostics::{TaskRecord, TaskStage, ThreadOperation, catch_panic};
use crate::task::{TaskControl, TaskHandle};
use crate::{ContextId, ManagedTask, Result, TaskId, VertxError};
use std::cell::Cell;
use std::collections::VecDeque;
use std::mem::DropGuard;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use tokio::sync::oneshot;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum BlockingOrder {
    Ordered,
    Unordered,
}

#[derive(Clone, Copy)]
struct Active {
    instance: u64,
    lane: Option<ContextId>,
    single: bool,
}

impl Active {
    fn holds_only_worker(self, instance: u64) -> bool {
        self.single && self.instance == instance
    }
}

thread_local! {
    static ACTIVE: Cell<Option<Active>> = const { Cell::new(None) };
}

pub(super) fn is_blocking() -> bool {
    ACTIVE.get().is_some()
}

pub(crate) fn holds_only_worker(instance: u64) -> bool {
    ACTIVE
        .get()
        .is_some_and(|active| active.holds_only_worker(instance))
}

const QUEUED: u8 = 0;
const RUNNING: u8 = 1;
const CANCELLED: u8 = 2;
const FINISHED: u8 = 3;

struct Control {
    state: AtomicU8,
    target: Active,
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
        ACTIVE.get().is_some_and(|current| {
            !self.is_finished()
                && (current.holds_only_worker(self.target.instance)
                    || (current.lane.is_some() && current.lane == self.target.lane))
        })
    }
}

struct Job {
    record: TaskRecord,
    run: Box<dyn FnOnce(TaskRecord, Result<()>) + Send>,
}

#[derive(Default)]
pub(super) struct Lane {
    active: bool,
    waiting: VecDeque<Job>,
}

impl Context {
    fn enqueue(&self, job: Job, order: BlockingOrder) -> Result<()> {
        if order == BlockingOrder::Ordered {
            let mut lane = self.data.blocking.lock().map_err(|_| {
                self.scope()
                    .blocking_poisoned
                    .store(true, Ordering::Release);
                VertxError::LockPoisoned {
                    component: "ordered_blocking",
                }
            })?;
            if lane.active {
                lane.waiting.push_back(job);
                return Ok(());
            }
            lane.active = true;
        }
        self.dispatch_next(job, order)
    }

    fn dispatch_next(&self, mut job: Job, order: BlockingOrder) -> Result<()> {
        loop {
            let owner = self.clone();
            job.record.stage(TaskStage::BlockingQueued);
            let result = self.data.executors.workers.submit_job(move || {
                let _next = DropGuard::new(owner, move |ctx| {
                    if order == BlockingOrder::Ordered
                        && let Some(next) = ctx.next_job()
                    {
                        let _ = ctx.dispatch_next(next, order);
                    }
                });
                (job.run)(job.record, Ok(()));
            });
            if result.is_ok() || order == BlockingOrder::Unordered {
                return result;
            }
            // A closed pool rejects every remaining slot. Release closures outside the lane lock.
            let Some(next) = self.next_job() else {
                return result;
            };
            job = next;
        }
    }

    fn next_job(&self) -> Option<Job> {
        // Do not dispatch a partially updated FIFO. Release queued jobs outside the lock.
        let mut lane = match self.data.blocking.lock() {
            Ok(lane) => lane,
            Err(error) => {
                self.scope()
                    .blocking_poisoned
                    .store(true, Ordering::Release);
                let waiting = std::mem::take(&mut error.into_inner().waiting);
                // Complete accepted jobs in their own Context. Dropping the
                // boxed closures here would leave their abort handles unfinished.
                for job in waiting {
                    (job.run)(
                        job.record,
                        Err(VertxError::LockPoisoned {
                            component: "ordered_blocking",
                        }),
                    );
                }
                return None;
            }
        };
        let next = lane.waiting.pop_front();
        lane.active = next.is_some();
        next
    }

    pub(crate) fn submit_blocking<F, T>(&self, f: F, order: BlockingOrder) -> Result<TaskHandle<T>>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let cleanup = self.cleanup;
        if cleanup && !Self::with_current(|c| c.is_some_and(|c| c.cleanup && c.same(self))) {
            return Err(self.scope().terminated());
        }
        let token = self.scope().admit_blocking(cleanup)?;
        let diag = self.diagnostics();
        let id = TaskId::next();
        let record = diag.task(
            id,
            self.id(),
            self.deployment_id(),
            TaskStage::BlockingOrderedWait,
        );
        let span = if diag.options.enabled() && diag.options.task_spans() {
            tracing::info_span!(
                "blocking_task",
                instance_id = diag.instance,
                deployment_id = self.deployment_id().as_ref().map(tracing::field::display),
                context_id = %self.id(),
                task_id = %id,
            )
        } else {
            tracing::Span::current()
        };
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        let control = Arc::new(Control {
            state: AtomicU8::new(QUEUED),
            target: Active {
                instance: diag.instance,
                lane: (order == BlockingOrder::Ordered).then_some(self.id()),
                single: self.data.executors.workers.threads() == 1,
            },
        });
        let (tx, rx) = oneshot::channel();
        let handle = ManagedTask::from_channel(id, rx, control.clone());
        let mut ctx = self.clone();
        ctx.cleanup = false;
        let run = move |mut record: TaskRecord, dispatch_result: Result<()>| {
            let result = {
                let _dispatch = tracing::dispatcher::set_default(&dispatch);
                let _span = span.enter();
                let _active =
                    DropGuard::new(ACTIVE.replace(Some(control.target)), |old| ACTIVE.set(old));
                let _ctx = ctx.enter();
                let _task = super::current::enter_task(id);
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
            control.state.store(FINISHED, Ordering::Release);
            drop(token);
            let _ = tx.send(result);
        };
        self.enqueue(
            Job {
                record,
                run: Box::new(run),
            },
            order,
        )?;
        Ok(TaskHandle(handle))
    }
}

macro_rules! blocking_methods {
    ($ty:ty, $get:expr) => {
        impl $ty {
            /// Submits blocking work immediately. Running work cannot be interrupted.
            pub fn spawn_blocking<F, T>(&self, f: F) -> Result<TaskHandle<T>>
            where
                F: FnOnce() -> T + Send + 'static,
                T: Send + 'static,
            {
                ($get)(self)?.submit_blocking(f, BlockingOrder::Unordered)
            }

            /// Submits blocking work in FIFO order within this logical context.
            pub fn spawn_ordered_blocking<F, T>(&self, f: F) -> Result<TaskHandle<T>>
            where
                F: FnOnce() -> T + Send + 'static,
                T: Send + 'static,
            {
                ($get)(self)?.submit_blocking(f, BlockingOrder::Ordered)
            }
        }
    };
}
blocking_methods!(
    crate::EventLoopContext,
    |c: &crate::EventLoopContext| -> Result<Context> {
        c.ctx.check_current()?;
        Ok(c.ctx.clone())
    }
);
blocking_methods!(
    crate::WorkerContext,
    |c: &crate::WorkerContext| -> Result<Context> {
        c.ctx.check_current()?;
        Ok(c.ctx.clone())
    }
);
blocking_methods!(
    crate::StopContext,
    |c: &crate::StopContext| -> Result<Context> { Ok(c.0.clone()) }
);
blocking_methods!(ContextHandle, ContextHandle::resolve);
