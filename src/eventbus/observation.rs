//! Bounded, best-effort observations. No exporter or periodic task on the runtime.
use crate::diagnostics::Diagnostics;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, mpsc};
use tokio::time::Instant;

const SHARDS: usize = 8;
const BATCH: usize = 64;
const CAPACITY: usize = 64;
const FLUSH: Duration = Duration::from_millis(100);

/// Per-instance collection of EventBus timings, independent of span propagation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MessageObservationMode {
    /// No observation channel or timing records.
    #[default]
    Off,
    /// Record the first delivery and then every Nth delivery, including its replies.
    Sampled {
        /// Sampling interval in deliveries.
        every: NonZeroU32,
    },
    /// Attempt to record every delivery. Export remains best effort.
    Full,
}

/// Result of a reply attempt or successful receipt at the requester.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplyOutcome {
    /// The service sent a response.
    Sent,
    /// The service sent an explicit failure.
    RequestRejected,
    /// The requester had already left.
    Closed,
    /// The requester received the response.
    Received,
}

/// A stage of a sampled delivery. Timings are measured on the producing thread.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageStage {
    /// Time spent waiting for mailbox admission.
    Enqueued(Duration),
    /// Time in the mailbox.
    Dequeued(Duration),
    /// Elapsed time in a managed handler, including async waits and cleanup.
    Processed(Duration),
    /// A request reply was attempted, or received by the requester.
    Reply(ReplyOutcome),
}

/// One delivery observation. Contains neither payloads nor headers.
/// Stages may be exported out of order. Correlate by message ID.
#[derive(Debug, Clone)]
pub struct MessageObservation {
    /// Instance that routed the delivery.
    pub instance_id: u64,
    /// Unique for the delivery and shared by all stages of a request.
    pub message_id: u64,
    /// Whether this delivery expects a reply.
    pub is_request: bool,
    /// Address as registered on the selected mailbox.
    pub address: Arc<str>,
    /// The observed stage.
    pub stage: MessageStage,
}

type Batch = Vec<MessageObservation>;
type Buffer = Mutex<Batch>;
thread_local! {
    // Only the index is local. Buffers remain drainable after thread exit.
    static SHARD: usize = {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        NEXT.fetch_add(1, Ordering::Relaxed) % SHARDS
    };
}

pub(super) struct Observations {
    every: u64,
    sequence: AtomicU64,
    buffers: [Buffer; SHARDS],
    tx: mpsc::Sender<Batch>,
    closed: AtomicBool,
    finish: Notify,
    diagnostics: Arc<Diagnostics>,
}

impl Observations {
    pub(super) fn channel(
        mode: MessageObservationMode,
        diagnostics: Arc<Diagnostics>,
    ) -> (Option<Arc<Self>>, Option<MessageObservationReceiver>) {
        let every = match mode {
            MessageObservationMode::Off => return (None, None),
            MessageObservationMode::Sampled { every } => u64::from(every.get()),
            MessageObservationMode::Full => 1,
        };
        let (tx, rx) = mpsc::channel(CAPACITY);
        let shared = Arc::new(Self {
            every,
            sequence: AtomicU64::new(0),
            buffers: Default::default(),
            tx,
            closed: AtomicBool::new(false),
            finish: Notify::new(),
            diagnostics,
        });
        (
            Some(shared.clone()),
            Some(MessageObservationReceiver {
                shared,
                rx,
                deadline: None,
            }),
        )
    }

    pub(super) fn sample(&self) -> bool {
        self.every == 1
            || self
                .sequence
                .fetch_add(1, Ordering::Relaxed)
                .is_multiple_of(self.every)
    }

    pub(super) fn lost(&self, count: usize) {
        self.diagnostics
            .dropped_message_observations
            .fetch_add(count as u64, Ordering::Relaxed);
    }

    pub(super) fn record(&self, event: MessageObservation) {
        let buffer = &self.buffers[SHARD.try_with(|i| *i).unwrap_or_default()];
        let Ok(mut batch) = buffer.try_lock() else {
            return self.lost(1);
        };
        if self.closed.load(Ordering::Acquire) || self.tx.is_closed() {
            return self.lost(1);
        }
        if batch.is_empty() {
            batch.reserve_exact(BATCH);
        }
        batch.push(event);
        if batch.len() == BATCH {
            let full = std::mem::take(&mut *batch);
            drop(batch);
            self.submit(full);
        }
    }

    fn submit(&self, batch: Batch) {
        if let Err(error) = self.tx.try_send(batch) {
            self.lost(error.into_inner().len());
        }
    }

    fn flush(&self) {
        for buffer in &self.buffers {
            let batch = match buffer.lock() {
                Ok(mut batch) => std::mem::take(&mut *batch),
                Err(error) => {
                    let discarded = std::mem::take(&mut *error.into_inner());
                    self.lost(discarded.len());
                    continue;
                }
            };
            if !batch.is_empty() {
                self.submit(batch);
            }
        }
    }

    pub(super) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.flush();
        self.finish.notify_one();
    }
}

/// Sole application-side reader of batches of at most 64 observations.
/// Dropping this handle discards buffered observations without stopping the bus.
pub struct MessageObservationReceiver {
    shared: Arc<Observations>,
    rx: mpsc::Receiver<Batch>,
    deadline: Option<Instant>,
}

impl MessageObservationReceiver {
    /// Receives a batch, flushing partial batches every 100 ms while polled.
    /// After runtime shutdown, drains available batches and then returns None.
    /// Call on a Tokio runtime with time enabled. Cancellation is safe.
    pub async fn recv_batch(&mut self) -> Option<Vec<MessageObservation>> {
        loop {
            let deadline = *self.deadline.get_or_insert_with(|| Instant::now() + FLUSH);
            tokio::select! {
                biased;
                () = self.shared.finish.notified() => self.rx.close(),
                () = tokio::time::sleep_until(deadline) => {
                    self.shared.flush();
                    self.deadline = None;
                }
                batch = self.rx.recv() => return batch,
            }
        }
    }
}

impl Drop for MessageObservationReceiver {
    fn drop(&mut self) {
        self.rx.close();
        self.shared.flush();
        while let Ok(batch) = self.rx.try_recv() {
            self.shared.lost(batch.len());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn poisoned_buffer_counts_discarded_samples_once() {
        let diagnostics = Diagnostics::new(1, Default::default());
        let (sink, _reader) =
            Observations::channel(MessageObservationMode::Full, diagnostics.clone());
        let sink = sink.unwrap();
        sink.record(MessageObservation {
            instance_id: 1,
            message_id: 1,
            is_request: false,
            address: "test".into(),
            stage: MessageStage::Enqueued(Duration::ZERO),
        });
        SHARD.with(|shard| crate::error::poison(&sink.buffers[*shard]));
        sink.flush();
        sink.flush();
        assert_eq!(diagnostics.snapshot().dropped_message_observations, 1);
    }
}
