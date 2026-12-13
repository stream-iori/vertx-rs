use std::time::Duration;

/// Lightweight counters and current synchronous operations are enabled by default.
/// Task and queue details are opt-in with bounded snapshot output; no history
/// is retained. Queue summary metadata scales with registered consumers.
#[derive(Debug, Clone)]
#[must_use = "pass the configured options to the operation"]
pub struct DiagnosticsOptions {
    enabled: bool,
    task_details: bool,
    queue_details: bool,
    max_queue_details: usize,
    max_task_details: usize,
    event_loop_poll_threshold: Duration,
    worker_poll_threshold: Duration,
    blocking_threshold: Duration,
    blocked_thread_check_interval: Option<Duration>,
}
impl Default for DiagnosticsOptions {
    fn default() -> Self {
        Self {
            enabled: true,
            task_details: false,
            queue_details: false,
            max_queue_details: 1024,
            max_task_details: 1024,
            event_loop_poll_threshold: Duration::from_millis(100),
            worker_poll_threshold: Duration::from_secs(1),
            blocking_threshold: Duration::from_secs(1),
            blocked_thread_check_interval: None,
        }
    }
}

impl DiagnosticsOptions {
    /// Enables or disables diagnostic collection.
    pub fn with_enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    /// Enables runtime counters, current operations and optional detail collection.
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// Controls whether snapshots include individual tasks.
    pub fn with_task_details(mut self, task_details: bool) -> Self {
        self.task_details = task_details;
        self
    }

    /// Includes individual live task records in a snapshot.
    pub fn task_details(&self) -> bool {
        self.task_details
    }

    /// Controls whether snapshots include individual queues.
    pub fn with_queue_details(mut self, queue_details: bool) -> Self {
        self.queue_details = queue_details;
        self
    }

    /// Includes individual registered queue records in a snapshot.
    pub fn queue_details(&self) -> bool {
        self.queue_details
    }

    /// Limits the number of queue details in a snapshot.
    pub fn with_max_queue_details(mut self, max_queue_details: usize) -> Self {
        self.max_queue_details = max_queue_details;
        self
    }

    /// Caps the number of queue details returned per snapshot.
    pub fn max_queue_details(&self) -> usize {
        self.max_queue_details
    }

    /// Limits the number of live task details tracked at once.
    pub fn with_max_task_details(mut self, max_task_details: usize) -> Self {
        self.max_task_details = max_task_details;
        self
    }

    /// Caps the number of task details tracked concurrently.
    pub fn max_task_details(&self) -> usize {
        self.max_task_details
    }

    /// Sets the warning threshold for EventLoop polls and drops.
    pub fn with_event_loop_poll_threshold(mut self, event_loop_poll_threshold: Duration) -> Self {
        self.event_loop_poll_threshold = event_loop_poll_threshold;
        self
    }

    /// Logs a slow synchronous poll or drop on an EventLoop after it returns.
    pub fn event_loop_poll_threshold(&self) -> Duration {
        self.event_loop_poll_threshold
    }

    /// Sets the warning threshold for Worker polls and drops.
    pub fn with_worker_poll_threshold(mut self, worker_poll_threshold: Duration) -> Self {
        self.worker_poll_threshold = worker_poll_threshold;
        self
    }

    /// Logs a slow synchronous poll or drop on a Worker after it returns.
    pub fn worker_poll_threshold(&self) -> Duration {
        self.worker_poll_threshold
    }

    /// Sets the warning threshold for blocking closures.
    pub fn with_blocking_threshold(mut self, blocking_threshold: Duration) -> Self {
        self.blocking_threshold = blocking_threshold;
        self
    }

    /// Logs a long blocking closure after it returns.
    pub fn blocking_threshold(&self) -> Duration {
        self.blocking_threshold
    }

    /// Sets the periodic thread check interval. Use None to disable it.
    pub fn with_blocked_thread_check_interval(
        mut self,
        blocked_thread_check_interval: Option<Duration>,
    ) -> Self {
        self.blocked_thread_check_interval = blocked_thread_check_interval;
        self
    }

    /// Spawns a separate thread to warn about operations still running above
    /// their threshold. `None` disables it and a zero interval is invalid.
    /// Requires diagnostics to be enabled.
    pub fn blocked_thread_check_interval(&self) -> Option<Duration> {
        self.blocked_thread_check_interval
    }
}
