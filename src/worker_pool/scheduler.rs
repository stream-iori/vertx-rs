use super::task::Task;
use crate::context::{ThreadIdentity, enter_thread};
use crate::{ContextId, Result, TaskId, VertxError};
use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Condvar, Mutex};

#[derive(Default)]
struct State {
    ready: VecDeque<ContextId>,
    // An entry owns one turn, either queued or currently running.
    lanes: HashMap<ContextId, VecDeque<Arc<Task>>>,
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

    pub(super) fn submit(&self, task: &Arc<Task>) -> Result<()> {
        {
            let mut state = self.state.lock().map_err(|_| VertxError::LockPoisoned {
                component: "worker_scheduler",
            })?;
            if state.closing {
                return Err(VertxError::VertxClosed);
            }
            state.live_tasks.insert(task.id, Arc::clone(task));
        }
        task.schedule();
        Ok(())
    }

    // Accepted tasks can still requeue during shutdown.
    pub(super) fn enqueue(&self, task: Arc<Task>) {
        let mut state = self
            .state
            .lock()
            .expect("cannot enqueue into a poisoned worker lane");
        let id = task.context_id;
        match state.lanes.entry(id) {
            Entry::Occupied(mut lane) => lane.get_mut().push_back(task),
            Entry::Vacant(lane) => {
                lane.insert(VecDeque::from([task]));
                state.ready.push_back(id);
                self.available.notify_one();
            }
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

    pub(super) fn run(&self, index: usize) {
        let _identity = enter_thread(ThreadIdentity::Worker(self.instance, index));
        while let Some(task) = self.next_task() {
            let id = task.context_id;
            // The lane remains scheduled until the poll or destructor returns.
            task.run(self);
            self.release_lane(id);
        }
    }

    fn next_task(&self) -> Option<Arc<Task>> {
        let mut state = self.state.lock().ok()?;
        loop {
            if let Some(id) = state.ready.pop_front() {
                let lane = state.lanes.get_mut(&id).expect("scheduled lane exists");
                return Some(lane.pop_front().expect("scheduled lane owns ready work"));
            }
            if state.closing && state.live_tasks.is_empty() {
                return None;
            }
            state = self.available.wait(state).ok()?;
        }
    }

    fn release_lane(&self, id: ContextId) {
        let mut state = self
            .state
            .lock()
            .expect("cannot reschedule a poisoned worker lane");
        if state.lanes[&id].is_empty() {
            state.lanes.remove(&id);
        } else {
            // This Worker is returning to next_task. Requeueing its own
            // lane does not add parallel work, even when another lane is first.
            state.ready.push_back(id);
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

    #[tokio::test]
    async fn poisoned_scheduler_rejects_jobs_and_exits_without_dispatch() {
        let scheduler = Arc::new(Scheduler::new(1));
        let (task, _) = Task::new(
            TaskId::next(),
            ContextId(1),
            tokio::runtime::Handle::current(),
            &scheduler,
            async { Ok(()) },
        );
        crate::error::poison(&scheduler.state);
        assert!(matches!(
            scheduler.submit(&task),
            Err(VertxError::LockPoisoned {
                component: "worker_scheduler"
            })
        ));
        scheduler.close();
        assert!(scheduler.next_task().is_none());
    }
}
