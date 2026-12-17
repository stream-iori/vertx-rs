use super::{AbortHandle, TaskId};
use std::collections::HashMap;

/// Tracks live tasks and covers a submission whose abort handle arrives late.
#[derive(Default)]
pub(crate) struct ActiveTasks {
    entries: HashMap<TaskId, Option<AbortHandle>>,
    aborting: bool,
}

impl ActiveTasks {
    pub fn register(&mut self, id: TaskId) {
        assert!(self.entries.insert(id, None).is_none(), "duplicate task ID");
    }

    /// Returns true if the caller must abort this handle after unlocking.
    pub fn attach(&mut self, id: TaskId, handle: &AbortHandle) -> bool {
        let Some(entry) = self.entries.get_mut(&id) else {
            return false;
        };
        if self.aborting {
            return true;
        }
        assert!(entry.is_none(), "abort handle already attached");
        *entry = Some(handle.clone());
        false
    }

    pub fn remove(&mut self, id: TaskId) -> Option<AbortHandle> {
        self.entries.remove(&id).flatten()
    }

    pub fn take_abort_handles(&mut self) -> Vec<AbortHandle> {
        self.aborting = true;
        self.entries.values_mut().filter_map(Option::take).collect()
    }
}
