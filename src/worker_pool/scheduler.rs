use super::task::Task;
use crate::context::{ThreadIdentity, enter_thread};
use crate::error::panic_error;
use crate::{Result, TaskId, VertxError};
use std::collections::{HashMap, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Condvar, Mutex};

#[derive(Default)]
struct Lane {
    ready_tasks: VecDeque<Arc<Task>>,
    scheduled: bool,
}

enum Dispatch {
    Context(u64),
    Blocking(Box<dyn FnOnce() + Send>),
}

#[derive(Default)]
struct State {
    ready: VecDeque<Dispatch>,
    lanes: HashMap<u64, Lane>,
    live_tasks: HashMap<TaskId, Arc<Task>>,
    closing: bool,
}

pub(super) struct Scheduler {
    pub(super) instance: u64,
    state: Mutex<State>,
    available: Condvar,
}

impl Scheduler {
    pub(super) fn new(instance: u64) -> Self {
        Self {
            instance,
            state: Mutex::new(State::default()),
            available: Condvar::new(),
        }
    }

    pub(super) fn submit(&self, task: Arc<Task>) -> Result<()> {
        {
            let mut state = self.state.lock().map_err(|_| VertxError::LockPoisoned {
                component: "worker_scheduler",
            })?;
            if state.closing {
                return Err(VertxError::VertxClosed);
            }
            state.live_tasks.insert(task.id, task.clone());
        }
        task.schedule();
        Ok(())
    }

    pub(super) fn submit_blocking(&self, job: impl FnOnce() + Send + 'static) -> Result<()> {
        let mut state = self.state.lock().map_err(|_| VertxError::LockPoisoned {
            component: "worker_scheduler",
        })?;
        if state.closing {
            return Err(VertxError::VertxClosed);
        }
        state.ready.push_back(Dispatch::Blocking(Box::new(job)));
        self.available.notify_one();
        Ok(())
    }

    // Accepted tasks can still requeue during shutdown.
    pub(super) fn enqueue(&self, task: Arc<Task>) {
        let mut state = self
            .state
            .lock()
            .expect("cannot enqueue into a poisoned worker lane");
        let id = task.lane;
        let lane = state.lanes.entry(id).or_default();
        lane.ready_tasks.push_back(task);
        // A running or queued lane cannot be polled by a second Worker.
        if !lane.scheduled {
            lane.scheduled = true;
            state.ready.push_back(Dispatch::Context(id));
            self.available.notify_one();
        }
    }

    pub(super) fn task_finished(&self, id: TaskId) {
        let mut state = self
            .state
            .lock()
            .expect("cannot retire tasks from a poisoned scheduler");
        let task = state.live_tasks.remove(&id);
        let last = state.closing && state.live_tasks.is_empty();
        drop(state);
        drop(task);
        if last {
            self.available.notify_all();
        }
    }

    pub(super) fn is_poisoned(&self) -> bool {
        self.state.is_poisoned()
    }

    pub(super) fn close(&self) {
        // Never dispatch from possibly inconsistent lanes. Wake all idle
        // workers so they can also exit on a poisoned lock.
        if let Ok(mut state) = self.state.lock() {
            state.closing = true;
        }
        self.available.notify_all();
    }

    pub(super) fn run(&self) {
        let _identity = enter_thread(ThreadIdentity::Worker(self.instance));
        while let Some(dispatch) = self.next_dispatch() {
            match dispatch {
                Dispatch::Context(id) => self.run_lane(id),
                Dispatch::Blocking(job) => {
                    if let Err(error) = catch_unwind(AssertUnwindSafe(job)) {
                        tracing::error!(
                            error_kind = panic_error(error).kind(),
                            "blocking result destructor panicked"
                        );
                    }
                }
            }
        }
    }

    fn next_dispatch(&self) -> Option<Dispatch> {
        let mut state = self.state.lock().ok()?;
        loop {
            if let Some(dispatch) = state.ready.pop_front() {
                return Some(dispatch);
            }
            if state.closing && state.live_tasks.is_empty() {
                return None;
            }
            state = self.available.wait(state).ok()?;
        }
    }

    fn run_lane(&self, id: u64) {
        let task = self
            .state
            .lock()
            .expect("cannot dispatch from a poisoned worker lane")
            .lanes
            .get_mut(&id)
            .expect("scheduled lane exists")
            .ready_tasks
            .pop_front()
            .expect("scheduled lane owns ready work");
        // Keep the lane scheduled until this poll or user destructor returns.
        task.run(self);

        let mut state = self
            .state
            .lock()
            .expect("cannot reschedule a poisoned worker lane");
        if state.lanes[&id].ready_tasks.is_empty() {
            state.lanes.remove(&id);
        } else {
            // This Worker is returning to next_dispatch. Requeueing its own
            // lane does not add parallel work, even when another lane is first.
            state.ready.push_back(Dispatch::Context(id));
        }
    }

    #[cfg(test)]
    pub(super) fn ready_is_empty(&self) -> bool {
        self.state.lock().unwrap().ready.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn poisoned_scheduler_rejects_jobs_and_exits_without_dispatch() {
        let scheduler = Scheduler::new(1);
        crate::error::poison(&scheduler.state);
        assert!(matches!(
            scheduler.submit_blocking(|| {}),
            Err(VertxError::LockPoisoned {
                component: "worker_scheduler"
            })
        ));
        scheduler.close();
        assert!(scheduler.next_dispatch().is_none());
    }
}
