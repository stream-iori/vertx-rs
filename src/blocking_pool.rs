//! Bounded pools for synchronous jobs, independent of EventLoop threads.
mod job;
mod queue;
mod registry;
mod thread_group;

pub(crate) use registry::{BlockingPools, PoolConfig, PoolId};

use crate::context::{Context, ThreadIdentity, enter_thread};
use crate::task::TaskHandle;
use crate::{Result, VertxError};
use queue::Queue;
use std::mem::DropGuard;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use thread_group::ThreadGroup;

/// A fixed blocking pool. The default has 16 threads and accepts 128 unfinished jobs.
/// Options are checked together when building the Vertx instance.
#[derive(Clone, Copy, Debug)]
#[must_use]
pub struct BlockingPoolOptions {
    threads: usize,
    max_tasks: usize,
    ordered: bool,
}

impl BlockingPoolOptions {
    /// Parallel by default. Set `threads > 0` and `max_tasks >= threads`.
    pub const fn new(threads: usize, max_tasks: usize) -> Self {
        Self {
            threads,
            max_tasks,
            ordered: false,
        }
    }

    /// Serializes jobs submitted by the same Context to this pool, in submission order.
    /// Other Contexts and other pools are independent.
    pub const fn with_ordered(mut self, ordered: bool) -> Self {
        self.ordered = ordered;
        self
    }

    /// Fixed number of OS threads.
    pub const fn threads(&self) -> usize {
        self.threads
    }

    /// Maximum running and queued jobs combined, including jobs waiting for ordering.
    pub const fn max_tasks(&self) -> usize {
        self.max_tasks
    }

    /// Whether this pool serializes jobs per Context.
    pub const fn ordered(&self) -> bool {
        self.ordered
    }
}

impl Default for BlockingPoolOptions {
    fn default() -> Self {
        Self::new(16, 128)
    }
}

pub(crate) struct BlockingPool {
    id: PoolId,
    name: Arc<str>,
    options: BlockingPoolOptions,
    in_flight: Arc<AtomicUsize>,
    queue: Arc<Queue>,
    group: ThreadGroup,
}

impl BlockingPool {
    fn start(
        instance: u64,
        id: PoolId,
        name: Arc<str>,
        options: BlockingPoolOptions,
        first_slot: usize,
    ) -> Result<Self> {
        let queue = Arc::new(Queue::default());
        let consumer = queue.clone();
        let group = ThreadGroup::start(
            &format!("vertx-rs-blocking-{name}"),
            options.threads,
            move |index| {
                let _identity = enter_thread(ThreadIdentity::Blocking {
                    instance,
                    pool: id,
                    slot: first_slot + index,
                });
                consumer.run();
            },
            || queue.close(),
        )?;
        Ok(Self {
            id,
            name,
            options,
            queue,
            group,
            in_flight: Arc::default(),
        })
    }

    pub fn submit<F, T>(&self, ctx: Context, cleanup: bool, work: F) -> Result<TaskHandle<T>>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let token = ctx.scope().admit_blocking(cleanup)?;
        // Reserve before tracing, capturing a closure or joining an ordered lane.
        // Only the count is shared. Job data is published under the queue lock.
        let max_tasks = self.options.max_tasks;
        self.in_flight
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                (count < max_tasks).then(|| count + 1)
            })
            .map_err(|_| {
                if self.queue.is_poisoned() {
                    return queue::poisoned();
                }
                VertxError::Overloaded {
                    pool: self.name.clone(),
                    max_tasks,
                }
            })?;
        let slot = DropGuard::new(self.in_flight.clone(), |count| {
            count.fetch_sub(1, Ordering::Relaxed);
        });
        let (job, handle) = job::Job::new(self, ctx, cleanup, work, slot, token);
        self.queue.push(job)?;
        Ok(handle)
    }

    fn join(&self) -> Vec<VertxError> {
        let mut errors = self.group.join();
        if self.queue.is_poisoned() {
            errors.push(queue::poisoned());
        }
        errors
    }
}

impl Drop for BlockingPool {
    fn drop(&mut self) {
        self.queue.close();
    }
}
