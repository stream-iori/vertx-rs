use super::{Executors, InstanceLifetime, InstanceServices, Vertx, VertxInner};

use crate::diagnostics::{BlockedThreadChecker, Diagnostics};
use crate::error::retain_failure;
use crate::eventloop::EventLoopPool;
use crate::eventloop::affinity::AffinityPlan;
use crate::runtime::CpuAffinity;
use crate::scope::WorkScope;
use crate::worker_pool::WorkerPool;
use crate::{EventBus, Result, VertxError};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;

/// Cooperative task drain options for shutdown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use = "pass the configured options to the operation"]
pub struct ShutdownOptions {
    task_drain_timeout: Duration,
}

impl Default for ShutdownOptions {
    fn default() -> Self {
        Self {
            task_drain_timeout: Duration::from_millis(500),
        }
    }
}

impl ShutdownOptions {
    /// Sets the cooperative exit period before remaining tasks are aborted.
    pub fn with_task_drain_timeout(mut self, task_drain_timeout: Duration) -> Self {
        self.task_drain_timeout = task_drain_timeout;
        self
    }

    /// Time for scoped tasks to exit cooperatively after the stop signal (default: 500 ms).
    /// Zero requests immediate task abort. Cleanup still waits for tasks to exit.
    pub fn task_drain_timeout(&self) -> Duration {
        self.task_drain_timeout
    }
}

/// Configures fixed execution pools and shutdown limits.
#[must_use = "builder settings take effect only when built"]
pub struct VertxBuilder {
    exception_handler: Option<crate::context::ExceptionHandler>,
    event_loop_threads: Option<usize>,
    event_loop_cpu_affinity: CpuAffinity,
    worker_threads: usize,
    shutdown_options: ShutdownOptions,
    diagnostics: crate::DiagnosticsOptions,
    message_observation: crate::eventbus::MessageObservationMode,
}
impl Default for VertxBuilder {
    fn default() -> Self {
        Self {
            exception_handler: None,
            event_loop_threads: None,
            event_loop_cpu_affinity: CpuAffinity::default(),
            worker_threads: 20,
            shutdown_options: ShutdownOptions::default(),
            diagnostics: crate::DiagnosticsOptions::default(),
            message_observation: Default::default(),
        }
    }
}
static NEXT_INSTANCE: AtomicU64 = AtomicU64::new(1);
impl VertxBuilder {
    /// Sets the default synchronous exception handler for this instance.
    ///
    /// Managed task and blocking panics, lifecycle failures, and message or TCP
    /// handler failures reach this handler unless the context has its own.
    /// Ordinary task outputs (including business errors) go only to the caller.
    /// The handler may run concurrently on multiple threads. Do not block it.
    /// Without a handler, failures go to tracing. Without a subscriber,
    /// available stack traces are printed to stderr.
    ///
    /// ```
    /// use vertx_rs::Vertx;
    /// let builder = Vertx::builder().exception_handler(|event| {
    ///     if let Some(trace) = event.error.trace() {
    ///         tracing::error!(kind = event.error.kind(), location = %trace.location, %trace);
    ///     }
    /// });
    /// ```
    pub fn exception_handler(
        mut self,
        handler: impl Fn(&crate::diagnostics::ExceptionEvent<'_>) + Send + Sync + 'static,
    ) -> Self {
        self.exception_handler = Some(Arc::new(handler));
        self
    }

    /// Configures counters, bounded task and queue details, and slow operation reporting.
    pub fn diagnostics(mut self, options: crate::DiagnosticsOptions) -> Self {
        self.diagnostics = options;
        self
    }
    /// Selects best-effort message observations for [`Vertx::take_message_observer`].
    pub fn message_observation(mut self, mode: crate::eventbus::MessageObservationMode) -> Self {
        self.message_observation = mode;
        self
    }

    /// Sets the fixed EventLoop count, overriding the CPU placement policy's
    /// default. Zero is rejected when built.
    pub fn event_loop_threads(mut self, n: usize) -> Self {
        self.event_loop_threads = Some(n);
        self
    }

    /// Configures EventLoop CPU placement. Linux defaults to [`CpuAffinity::Auto`]
    /// with one thread per available unit of parallelism, capped by the allowed
    /// CPU count. Explicitly requesting more threads reuses CPUs in round-robin
    /// order. With [`CpuAffinity::Disabled`] or outside Linux the default count
    /// is twice the available parallelism.
    ///
    /// ```
    /// use vertx_rs::{Vertx, runtime::CpuAffinity};
    /// let builder = Vertx::builder().event_loop_cpu_affinity(CpuAffinity::Disabled);
    /// ```
    pub fn event_loop_cpu_affinity(mut self, policy: CpuAffinity) -> Self {
        self.event_loop_cpu_affinity = policy;
        self
    }

    /// Sets the shared Worker/Future/blocking thread count; zero is rejected when built.
    pub fn worker_threads(mut self, n: usize) -> Self {
        self.worker_threads = n;
        self
    }
    /// Configures the cooperative task drain grace (default 500 ms).
    /// Zero requests immediate abort of remaining tasks. Use
    /// [`tokio::time::timeout`] to limit how long a caller waits for shutdown.
    pub fn shutdown_options(mut self, options: ShutdownOptions) -> Self {
        self.shutdown_options = options;
        self
    }
    /// Creates an instance, joining startup threads before returning a failure.
    ///
    /// The first build chains a process-wide panic hook to capture managed
    /// stacks before unwinding. A later custom hook must call the previous hook
    /// to preserve capture. See [`crate::diagnostics::abort_on_panic`].
    ///
    /// Zero thread counts, a zero blocked thread check interval,
    /// and thread counts whose pool storage cannot be reserved return [`VertxError::InvalidOptions`].
    /// Runtime/thread creation errors return [`VertxError::Other`] with the failed
    /// stage and underlying error text. Rollback errors are retained in
    /// [`VertxError::LifecycleFailed`]. No business work runs during rollback.
    ///
    /// ```
    /// use vertx_rs::{Result, Vertx};
    ///
    /// #[tokio::main(flavor = "current_thread")]
    /// async fn main() -> Result<()> {
    ///     let vertx = Vertx::builder().event_loop_threads(1).worker_threads(2).build()?;
    ///     vertx.close().await
    /// }
    /// ```
    pub fn build(self) -> Result<Vertx> {
        self.build_with_pools(EventLoopPool::new, WorkerPool::new)
    }

    fn build_with_pools<E, W>(self, event_loops: E, workers: W) -> Result<Vertx>
    where
        E: FnOnce(usize, u64, AffinityPlan) -> Result<EventLoopPool>,
        W: FnOnce(usize, u64) -> Result<WorkerPool>,
    {
        self.validate()?;
        crate::diagnostics::install_panic_hook();
        let instance = NEXT_INSTANCE.fetch_add(1, Ordering::Relaxed);
        let affinity = AffinityPlan::discover(self.event_loop_cpu_affinity, instance);
        let loop_count = self.event_loop_threads.unwrap_or_else(|| {
            affinity.default_size(std::thread::available_parallelism().map_or(1, usize::from))
        });
        let diagnostics = Diagnostics::new(instance, self.diagnostics);
        let checker = BlockedThreadChecker::start(&diagnostics)?;
        let pools = event_loops(loop_count, instance, affinity).and_then(|event_loops| {
            let workers = workers(self.worker_threads, instance)
                .map_err(|error| event_loops.rollback_initialization(error))?;
            Ok((event_loops, workers))
        });
        let (event_loops, workers) = match pools {
            Ok(pools) => pools,
            Err(error) => {
                let mut outcome = Err(error);
                if let Some(checker) = checker
                    && let Err(cleanup) = checker.stop_and_join()
                {
                    retain_failure(&mut outcome, cleanup);
                }
                return Err(outcome.expect_err("startup failed"));
            }
        };
        Ok(Self::assemble(
            self.shutdown_options,
            self.message_observation,
            self.exception_handler,
            diagnostics,
            checker,
            event_loops,
            workers,
        ))
    }

    fn validate(&self) -> Result<()> {
        if self.event_loop_threads == Some(0) || self.worker_threads == 0 {
            return Err(VertxError::InvalidOptions(
                "thread counts must be positive".into(),
            ));
        }
        if self.diagnostics.blocked_thread_check_interval() == Some(Duration::ZERO) {
            return Err(VertxError::InvalidOptions(
                "blocked thread check interval must be positive".into(),
            ));
        }
        Ok(())
    }

    fn assemble(
        shutdown_options: ShutdownOptions,
        message_observation: crate::eventbus::MessageObservationMode,
        exception_handler: Option<crate::context::ExceptionHandler>,
        diagnostics: Arc<Diagnostics>,
        checker: Option<BlockedThreadChecker>,
        event_loops: EventLoopPool,
        workers: WorkerPool,
    ) -> Vertx {
        let scope = Arc::new(WorkScope::instance());
        let event_bus = EventBus::new(&scope, diagnostics.clone(), message_observation);
        let inner = Arc::new(VertxInner {
            executors: Arc::new(Executors {
                event_loops,
                workers,
            }),
            services: Arc::new(InstanceServices {
                diagnostics,
                event_bus,
                tcp: crate::net::TcpListeners::default(),
                exceptions: crate::context::ExceptionHandlers::new(exception_handler),
            }),
            lifetime: Arc::new(InstanceLifetime {
                scope,
                shutdown_options,
            }),
            deployments: Default::default(),
            close_result: watch::channel(None).0,
            blocked_thread_checker: Mutex::new(checker),
        });
        Vertx { inner }
    }
}

#[cfg(test)]
mod tests {
    use crate::eventloop::EventLoopPool;
    use crate::worker_pool::WorkerPool;
    use crate::{DiagnosticsOptions, Result, Vertx, VertxError};
    use std::cell::RefCell;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    struct ExitProbe(Arc<AtomicUsize>);
    impl Drop for ExitProbe {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    thread_local! {
        static EXIT_PROBE: RefCell<Option<ExitProbe>> = const { RefCell::new(None) };
    }

    #[rstest::rstest]
    #[case::event_loop(0, 1, None)]
    #[case::worker(1, 0, None)]
    #[case::check_interval(1, 1, Some(Duration::ZERO))]
    fn invalid_options_are_rejected_before_pool_creation(
        #[case] event_loops: usize,
        #[case] workers: usize,
        #[case] check_interval: Option<Duration>,
    ) {
        let result = Vertx::builder()
            .event_loop_threads(event_loops)
            .worker_threads(workers)
            .diagnostics(
                DiagnosticsOptions::default().with_blocked_thread_check_interval(check_interval),
            )
            .build_with_pools(
                |_, _, _| panic!("invalid options must not create event loops"),
                |_, _| panic!("invalid options must not create workers"),
            );
        assert!(matches!(result, Err(VertxError::InvalidOptions(_))));
    }

    #[test]
    fn oversized_event_loop_pool_is_rejected_before_starting_threads() {
        let result = Vertx::builder()
            .event_loop_threads(usize::MAX)
            .build_with_pools(
                |count, instance, affinity| {
                    EventLoopPool::with_runtime_factory(count, instance, affinity, |_| {
                        panic!("oversized pool must not start event loops")
                    })
                },
                |_, _| panic!("oversized EventLoop pool must not start workers"),
            );
        assert!(
            matches!(result, Err(VertxError::InvalidOptions(message)) if message.contains("EventLoop"))
        );
    }

    #[test]
    fn worker_initialization_failure_joins_event_loops_before_returning() {
        let error = build_with_worker_failure(1, |_, _| {
            Err(VertxError::other("injected worker pool failure"))
        });
        assert!(
            matches!(error, VertxError::Other(failure) if failure.message == "injected worker pool failure")
        );
    }

    #[test]
    fn oversized_worker_pool_joins_event_loops_before_returning() {
        let error = build_with_worker_failure(usize::MAX, WorkerPool::new);
        assert!(matches!(error, VertxError::InvalidOptions(message) if message.contains("Worker")));
    }

    fn build_with_worker_failure(
        worker_threads: usize,
        start_workers: impl FnOnce(usize, u64) -> Result<WorkerPool>,
    ) -> VertxError {
        let exited = Arc::new(AtomicUsize::new(0));
        let probe = exited.clone();
        let error = Vertx::builder()
            .event_loop_threads(2)
            .worker_threads(worker_threads)
            .diagnostics(
                DiagnosticsOptions::default()
                    .with_blocked_thread_check_interval(Some(Duration::from_secs(60))),
            )
            .build_with_pools(
                move |count, instance, affinity| {
                    EventLoopPool::with_runtime_factory(count, instance, affinity, move |_| {
                        EXIT_PROBE.with(|slot| *slot.borrow_mut() = Some(ExitProbe(probe.clone())));
                        tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                    })
                },
                start_workers,
            )
            .err()
            .expect("initializing workers must fail");
        assert_eq!(
            exited.load(Ordering::SeqCst),
            2,
            "build must join startup threads before returning"
        );
        error
    }
}
