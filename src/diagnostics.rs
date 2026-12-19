//! Failure reporting and read-only sampling. Snapshots are not globally transactional.

pub use crate::context::{ContextId, ErrorPhase, ErrorSource, ExceptionEvent};
pub use crate::eventloop::EventLoopId;
pub use crate::execution_info::{ExecutionInfo, ExecutorThread};
pub use crate::threading_model::ThreadingModel;

mod blocked_thread_checker;
mod failure;
mod logging;
mod options;
mod queue;
mod registry;
mod snapshot;
mod stage;
mod task;
mod thread;

pub(crate) use blocked_thread_checker::BlockedThreadChecker;
pub use failure::{ErrorTrace, Failure, enable_process_abort_on_panic};
pub(crate) use failure::{
    catch_future, catch_panic, install_panic_hook, panic_error, resume_panic, thread_entry,
};
pub(crate) use logging::{lifecycle_log, log_drop_failure, log_trace};
pub use options::DiagnosticsOptions;
pub(crate) use queue::QueueStats;
pub(crate) use registry::Diagnostics;
pub use snapshot::{
    AffinityStatus, DeploymentSnapshot, DiagnosticsSnapshot, EventLoopAffinity, QueueSnapshot,
    TaskSnapshot, ThreadSnapshot,
};
pub use stage::{CloseStage, DeploymentStage, TaskStage, ThreadOperation};
pub(crate) use task::TaskRecord;

// Keep the tracing target stable when splitting the implementation into submodules.
const LOG_TARGET: &str = module_path!();
