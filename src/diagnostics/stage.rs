use std::fmt;

/// Lifecycle phase of a deployment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeploymentStage {
    /// Registered for startup and awaiting executor dispatch.
    Queued,
    /// Constructing the verticle or running its start callback.
    Starting,
    /// The deployment's start callback completed successfully.
    Running,
    /// Draining tasks, children, or blocking work during teardown.
    Quiescing,
    /// Running the stop callback.
    Stopping,
    /// The deployment ended and its snapshot record was removed.
    Stopped,
}

impl DeploymentStage {
    /// Returns the phase name used in logs.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Quiescing => "quiescing",
            Self::Stopping => "stopping",
            Self::Stopped => "stopped",
        }
    }
}

impl fmt::Display for DeploymentStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Sampled phase of instance shutdown.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CloseStage {
    /// The instance is running with no shutdown phase recorded.
    Running,
    /// Stage sampling is disabled or the diagnostics registry is unavailable.
    #[default]
    Disabled,
    /// Draining selected TCP services before stopping the instance.
    Draining,
    /// Stopping deployments and draining instance tasks and services.
    Deployments,
    /// Waiting for remaining instance-level blocking work.
    Blocking,
    /// Stopping and joining Worker and blocking pool threads.
    WorkerJoin,
    /// Stopping and joining EventLoop threads.
    EventLoopJoin,
    /// Shutdown completed successfully and executor threads were joined.
    Closed,
    /// An error was recorded as the shutdown result.
    Failed,
}

impl CloseStage {
    /// Returns the phase name used in logs.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Disabled => "disabled",
            Self::Draining => "draining",
            Self::Deployments => "deployments",
            Self::Blocking => "blocking",
            Self::WorkerJoin => "worker_join",
            Self::EventLoopJoin => "event_loop_join",
            Self::Closed => "closed",
            Self::Failed => "failed",
        }
    }
}

impl fmt::Display for CloseStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Synchronous operation running on a managed thread when sampled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ThreadOperation {
    /// Polling a managed future.
    FuturePoll,
    /// Destroying a managed future.
    FutureDrop,
    /// Running a blocking job on a blocking pool thread.
    Blocking,
}

impl ThreadOperation {
    /// Returns the operation name used in logs.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FuturePoll => "future_poll",
            Self::FutureDrop => "future_drop",
            Self::Blocking => "blocking",
        }
    }
}

impl fmt::Display for ThreadOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Current scheduling phase of a managed task or blocking operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskStage {
    /// Submitted or woken and awaiting its next poll.
    Ready,
    /// Returned `Pending` and awaits a wake.
    Waiting,
    /// Executing a synchronous future poll.
    Polling,
    /// Awaiting the source Context's FIFO blocking admission.
    BlockingOrderedWait,
    /// Ready in the selected blocking pool.
    BlockingQueued,
    /// Executing on a blocking pool thread.
    BlockingRunning,
}
