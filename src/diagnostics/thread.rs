//! One fixed slot per executor thread. Only its owner publishes operations.
use super::{Diagnostics, EventLoopAffinity, TaskRecord, ThreadOperation, ThreadSnapshot};
use crate::context::{ThreadIdentity, thread_identity};
use crate::{ContextId, EventLoopId, TaskId};
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};
use std::sync::atomic::{AtomicU8, AtomicU64};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

pub(super) struct Threads {
    origin: Instant,
    event_loops: Box<[Slot]>,
    blocking_threads: Box<[Slot]>,
}

#[repr(align(128))]
struct Slot {
    thread_id: ThreadId,
    event_loop_id: Option<EventLoopId>,
    // Even while idle, odd while a complete operation is published.
    generation: AtomicU64,
    started_ns: AtomicU64,
    task: AtomicU64,
    context: AtomicU64,
    operation: AtomicU8,
    warned: AtomicU64,
}

impl Diagnostics {
    pub(crate) fn register_threads(
        &self,
        event_loops: &[EventLoopAffinity],
        blocking_threads: impl Iterator<Item = ThreadId>,
    ) {
        if !self.options.enabled() || self.options.blocked_thread_check_interval().is_none() {
            return;
        }
        self.threads.get_or_init(|| Threads {
            origin: Instant::now(),
            event_loops: event_loops
                .iter()
                .map(|entry| Slot::new(entry.thread_id, Some(entry.event_loop_id)))
                .collect(),
            blocking_threads: blocking_threads.map(|id| Slot::new(id, None)).collect(),
        });
    }

    pub(crate) fn operation(
        &self,
        record: &TaskRecord,
        operation: ThreadOperation,
    ) -> Option<OperationGuard<'_>> {
        let threads = self.threads.get()?;
        let slot = match thread_identity()? {
            ThreadIdentity::EventLoop(instance, id) if instance == self.instance => {
                threads.event_loops.get(id.0)?
            }
            ThreadIdentity::Blocking {
                instance,
                slot: index,
                ..
            } if instance == self.instance => threads.blocking_threads.get(index)?,
            _ => return None,
        };
        slot.enter(threads.origin, record, operation)
    }

    fn samples(&self) -> impl Iterator<Item = (&Slot, u64, ThreadSnapshot)> {
        self.threads.get().into_iter().flat_map(|threads| {
            threads
                .event_loops
                .iter()
                .chain(&threads.blocking_threads)
                .filter_map(move |slot| {
                    let (generation, snapshot) = slot.sample(threads.origin)?;
                    Some((slot, generation, snapshot))
                })
        })
    }

    pub(super) fn active_operations(&self) -> impl Iterator<Item = ThreadSnapshot> {
        self.samples().map(|(_, _, snapshot)| snapshot)
    }

    // Only the checker marks warnings. A later operation has a new generation.
    pub(super) fn take_blocked_operations(&self) -> impl Iterator<Item = ThreadSnapshot> {
        self.samples().filter_map(|(slot, generation, snapshot)| {
            if snapshot.started_at.elapsed() < self.threshold(&snapshot)
                || slot.warned.load(Relaxed) == generation
            {
                return None;
            }
            slot.warned.store(generation, Relaxed);
            Some(snapshot)
        })
    }

    pub(super) fn threshold(&self, snapshot: &ThreadSnapshot) -> Duration {
        if snapshot.event_loop_id.is_some() {
            self.options.event_loop_threshold()
        } else {
            self.options.blocking_threshold()
        }
    }
}

impl Slot {
    fn new(thread_id: ThreadId, event_loop_id: Option<EventLoopId>) -> Self {
        Self {
            thread_id,
            event_loop_id,
            generation: AtomicU64::new(0),
            started_ns: AtomicU64::new(0),
            task: AtomicU64::new(0),
            context: AtomicU64::new(0),
            operation: AtomicU8::new(0),
            warned: AtomicU64::new(0),
        }
    }

    fn enter(
        &self,
        origin: Instant,
        record: &TaskRecord,
        operation: ThreadOperation,
    ) -> Option<OperationGuard<'_>> {
        let idle = self.generation.load(Relaxed);
        if idle & 1 != 0 {
            // Nested work must not reset the outer operation's elapsed time.
            return None;
        }
        self.started_ns
            .store(origin.elapsed().as_nanos() as u64, Release);
        self.task.store(record.id.0, Release);
        self.context.store(record.context_id.0, Release);
        self.operation.store(operation as u8, Release);
        self.generation.store(idle.wrapping_add(1), Release);
        Some(OperationGuard {
            slot: self,
            idle: idle.wrapping_add(2),
        })
    }

    fn sample(&self, origin: Instant) -> Option<(u64, ThreadSnapshot)> {
        let generation = self.generation.load(Acquire);
        if generation & 1 == 0 {
            return None;
        }
        let kind = self.operation.load(Acquire);
        let snapshot = ThreadSnapshot {
            thread_id: self.thread_id,
            event_loop_id: self.event_loop_id,
            started_at: origin + Duration::from_nanos(self.started_ns.load(Acquire)),
            task_id: TaskId(self.task.load(Acquire)),
            context_id: ContextId(self.context.load(Acquire)),
            operation: match kind {
                x if x == ThreadOperation::FuturePoll as u8 => ThreadOperation::FuturePoll,
                x if x == ThreadOperation::FutureDrop as u8 => ThreadOperation::FutureDrop,
                x if x == ThreadOperation::Blocking as u8 => ThreadOperation::Blocking,
                _ => return None,
            },
        };
        // Acquiring any field from the next operation also observes the intervening
        // idle generation. Skip a racing sample instead of retrying on the executor.
        (self.generation.load(Acquire) == generation).then_some((generation, snapshot))
    }
}

pub(crate) struct OperationGuard<'a> {
    slot: &'a Slot,
    idle: u64,
}

impl Drop for OperationGuard<'_> {
    fn drop(&mut self) {
        self.slot.generation.store(self.idle, Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::enter_thread;
    use crate::diagnostics::{DiagnosticsOptions, TaskStage};

    #[test]
    fn only_the_outer_operation_is_timed_and_each_run_can_warn_once() {
        let diagnostics = Diagnostics::new(
            1,
            DiagnosticsOptions::default().with_blocking_threshold(Duration::ZERO),
        );
        diagnostics.register_threads(&[], std::iter::once(std::thread::current().id()));
        let _blocking = enter_thread(ThreadIdentity::Blocking {
            instance: 1,
            pool: crate::blocking_pool::PoolId::DEFAULT,
            slot: 0,
        });
        let outer = diagnostics.task(TaskId::next(), ContextId(1), None, TaskStage::Ready);
        let inner = diagnostics.task(TaskId::next(), ContextId(2), None, TaskStage::Ready);
        for _ in 0..2 {
            let guard = diagnostics
                .operation(&outer, ThreadOperation::FuturePoll)
                .unwrap();
            assert!(
                diagnostics
                    .operation(&inner, ThreadOperation::FutureDrop)
                    .is_none()
            );
            let current = diagnostics.snapshot().active_thread_operations;
            assert_eq!(current.len(), 1);
            assert_eq!(current[0].task_id, outer.id);
            assert_eq!(diagnostics.take_blocked_operations().count(), 1);
            assert_eq!(diagnostics.take_blocked_operations().count(), 0);
            drop(guard);
            assert!(diagnostics.snapshot().active_thread_operations.is_empty());
        }
    }

    #[test]
    fn samples_do_not_mix_consecutive_operations_on_a_busy_blocking_thread() {
        let diagnostics = Diagnostics::new(1, DiagnosticsOptions::default());
        let first = diagnostics.task(TaskId::next(), ContextId(1), None, TaskStage::Ready);
        let second = diagnostics.task(TaskId::next(), ContextId(2), None, TaskStage::Ready);
        let first_id = first.id;
        let second_id = second.id;
        let owner = diagnostics.clone();
        let (started, wait) = std::sync::mpsc::sync_channel(0);
        let blocking = std::thread::spawn(move || {
            let _blocking = enter_thread(ThreadIdentity::Blocking {
                instance: 1,
                pool: crate::blocking_pool::PoolId::DEFAULT,
                slot: 0,
            });
            owner.register_threads(&[], std::iter::once(std::thread::current().id()));
            started.send(()).unwrap();
            for _ in 0..10_000 {
                drop(owner.operation(&first, ThreadOperation::FuturePoll));
                drop(owner.operation(&second, ThreadOperation::Blocking));
            }
        });
        wait.recv().unwrap();
        while !blocking.is_finished() {
            for sample in diagnostics.active_operations() {
                let expected = if sample.task_id == first_id {
                    (ContextId(1), ThreadOperation::FuturePoll)
                } else {
                    assert_eq!(sample.task_id, second_id);
                    (ContextId(2), ThreadOperation::Blocking)
                };
                assert_eq!((sample.context_id, sample.operation), expected);
            }
        }
        blocking.join().unwrap();
        assert!(diagnostics.active_operations().next().is_none());
    }

    #[test]
    fn disabled_sampling_skips_slots_even_when_task_counters_are_enabled() {
        let diagnostics = Diagnostics::new(
            1,
            DiagnosticsOptions::default().with_blocked_thread_check_interval(None),
        );
        diagnostics.register_threads(&[], std::iter::once(std::thread::current().id()));
        assert!(diagnostics.threads.get().is_none());
        let record = diagnostics.task(TaskId::next(), ContextId(1), None, TaskStage::Ready);
        assert!(
            diagnostics
                .operation(&record, ThreadOperation::Blocking)
                .is_none()
        );
        assert_eq!(diagnostics.snapshot().active_tasks, 1);
    }
}
