use super::job::Job;
use crate::diagnostics::TaskStage;
use crate::{ContextId, Result, VertxError};
use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::sync::{Condvar, Mutex};

#[derive(Default)]
struct State {
    ready: VecDeque<Job>,
    // An entry means one job is ready or running. Only its successors wait here.
    waiting: HashMap<ContextId, VecDeque<Job>>,
    closing: bool,
}

impl State {
    fn ready(&mut self, job: Job) {
        job.record.stage(TaskStage::BlockingQueued);
        self.ready.push_back(job);
    }
}

#[derive(Default)]
pub(super) struct Queue {
    state: Mutex<State>,
    available: Condvar,
}

impl Queue {
    pub fn push(&self, job: Job) -> Result<()> {
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        if state.closing {
            return Err(VertxError::VertxClosed);
        }
        if let Some(id) = job.lane {
            match state.waiting.entry(id) {
                Entry::Occupied(mut lane) => {
                    lane.get_mut().push_back(job);
                    return Ok(());
                }
                Entry::Vacant(lane) => {
                    lane.insert(VecDeque::new());
                }
            }
        }
        state.ready(job);
        self.available.notify_one();
        Ok(())
    }

    pub fn run(&self) {
        while let Some(job) = self.next() {
            let lane = job.lane;
            job.execute(Ok(()));
            if let Some(id) = lane {
                self.advance(id);
            }
        }
        if self.is_poisoned() {
            // Never dispatch a damaged FIFO. Take ownership before dropping any
            // captures, restoring each job's Context and notifying its waiter.
            let pending = std::mem::take(
                &mut *self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            );
            self.available.notify_all();
            for job in pending
                .ready
                .into_iter()
                .chain(pending.waiting.into_values().flatten())
            {
                job.execute(Err(poisoned()));
            }
        }
    }

    fn next(&self) -> Option<Job> {
        let mut state = self.state.lock().ok()?;
        loop {
            if let Some(job) = state.ready.pop_front() {
                return Some(job);
            }
            if state.closing {
                return None;
            }
            state = self.available.wait(state).ok()?;
        }
    }

    fn advance(&self, id: ContextId) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        let waiting = state
            .waiting
            .get_mut(&id)
            .expect("running job owns its ordered lane");
        if let Some(next) = waiting.pop_front() {
            // This thread returns to next() immediately. No new parallelism.
            state.ready(next);
        } else {
            state.waiting.remove(&id);
        }
    }

    pub fn close(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.closing = true;
        }
        self.available.notify_all();
    }

    pub fn is_poisoned(&self) -> bool {
        self.state.is_poisoned()
    }
}

pub(super) fn poisoned() -> VertxError {
    VertxError::LockPoisoned {
        component: "blocking_queue",
    }
}

#[cfg(test)]
mod tests {
    use crate::VertxError;
    use crate::blocking_pool::PoolId;
    use crate::context::Context;

    #[tokio::test]
    async fn poisoned_ordered_lane_finishes_queued_jobs_without_invoking_them() {
        use std::time::Duration;
        let vertx = crate::Vertx::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .default_blocking_pool(
                crate::runtime::BlockingPoolOptions::new(1, 2).with_ordered(true),
            )
            .build()
            .unwrap();
        let handle = vertx.new_context().unwrap();
        let pool = vertx.inner.executors.blocking.get(PoolId::DEFAULT);
        let (release, wait) = std::sync::mpsc::channel();
        let (started, ready) = tokio::sync::oneshot::channel();
        let first = handle
            .spawn_blocking(move || {
                started.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(5))
            })
            .unwrap();
        ready.await.unwrap();
        let (dropped, probe) = tokio::sync::oneshot::channel();
        let guard = std::mem::DropGuard::new(dropped, |tx| {
            let _ = tx.send(Context::current().map(|ctx| ctx.id()));
        });
        let second = handle
            .spawn_blocking(move || {
                drop(guard);
                panic!("queued job must not run");
            })
            .unwrap();
        let abort = second.abort_handle();
        crate::error::poison(&pool.queue.state);
        assert!(matches!(
            handle.spawn_blocking(|| ()),
            Err(VertxError::LockPoisoned {
                component: "blocking_queue"
            })
        ));
        release.send(()).unwrap();
        first.await.unwrap().unwrap();
        assert!(matches!(
            second.await,
            Err(crate::task::JoinError::Executor(_))
        ));
        assert!(abort.is_finished());
        assert_eq!(probe.await.unwrap(), Some(handle.id()));
        assert!(
            matches!(vertx.close().await, Err(VertxError::CleanupFailed(errors)) if
        matches!(errors.as_slice(), [VertxError::LockPoisoned {component: "blocking_queue"}]))
        );
    }
}
