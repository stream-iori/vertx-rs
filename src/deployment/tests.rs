//! Tests that need direct access to the private dispatch path.

// The public integration target and these unit tests share fixtures.
#[allow(
    dead_code,
    reason = "each test target uses a different subset of the fixtures"
)]
#[path = "../../tests/integration/support.rs"]
mod support;

mod blocking;
mod context;
mod deployment_tree;
mod diagnostics;
mod errors;
mod facade;
mod shutdown;
mod streams;
mod tcp_server;
mod timers;
mod tracing_propagation;
mod worker;

use crate::{DeploymentId, ExecutionInfo, ExecutorThread};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

struct WorkerDropProbe {
    id: DeploymentId,
    dropped: Arc<AtomicUsize>,
    panic: bool,
}

impl Drop for WorkerDropProbe {
    fn drop(&mut self) {
        assert!(matches!(
            ExecutionInfo::current().map(|info| info.executor_thread),
            Some(ExecutorThread::Worker)
        ));
        assert_eq!(
            ExecutionInfo::current().unwrap().deployment_id,
            Some(self.id)
        );
        self.dropped.fetch_add(1, Ordering::SeqCst);
        assert!(!self.panic, "worker destructor panic");
    }
}
