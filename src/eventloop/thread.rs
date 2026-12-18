use super::EventLoopId;
use super::affinity::platform;
use super::task::Command;
use crate::context::{ThreadIdentity, enter_thread};
use std::io;
use std::sync::Mutex;
use std::sync::mpsc::{SyncSender, sync_channel};
use std::thread::{self, JoinHandle, ThreadId};
use tokio::runtime::{Handle, Runtime};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio::task::LocalSet;
use tokio_util::sync::CancellationToken;

struct Ready {
    thread: ThreadId,
    driver: Handle,
    affinity_error: Option<io::Error>,
}

pub(super) struct EventLoop {
    pub(super) admission: Mutex<Option<UnboundedSender<Box<dyn Command>>>>,
    pub(super) thread: ThreadId,
    pub(super) driver: Handle,
    stop: CancellationToken,
}

impl EventLoop {
    pub(super) fn start<F>(
        instance: u64,
        id: EventLoopId,
        cpu: Option<usize>,
        runtime_factory: F,
        handles: &mut Vec<JoinHandle<()>>,
    ) -> io::Result<(Self, Option<io::Error>)>
    where
        F: FnOnce() -> io::Result<Runtime> + Send + 'static,
    {
        let (sender, receiver) = mpsc::unbounded_channel();
        let (ready, startup) = sync_channel(1);
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let handle = thread::Builder::new()
            .name("vertx-rs-eventloop".into())
            .spawn(crate::diagnostics::thread_entry(move || {
                run(instance, id, cpu, runtime_factory, ready, receiver, stopped)
            }))?;
        // Keep the handle before the handshake so rollback can join a failed startup.
        handles.push(handle);
        let Ready {
            thread,
            driver,
            affinity_error,
        } = startup
            .recv()
            .map_err(|_| io::Error::other("event loop initialization thread terminated"))??;
        let event_loop = Self {
            admission: Mutex::new(Some(sender)),
            thread,
            driver,
            stop,
        };
        Ok((event_loop, affinity_error))
    }

    pub(super) fn begin_stop(&self) {
        let sender = self
            .admission
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        drop(sender);
        self.stop.cancel();
    }
}

fn run(
    instance: u64,
    id: EventLoopId,
    cpu: Option<usize>,
    runtime_factory: impl FnOnce() -> io::Result<Runtime>,
    ready: SyncSender<io::Result<Ready>>,
    receiver: UnboundedReceiver<Box<dyn Command>>,
    stopped: CancellationToken,
) {
    let _identity = enter_thread(ThreadIdentity::EventLoop(instance, id));
    let affinity_error = cpu.and_then(|cpu| platform::bind(cpu).err());
    let mut receiver = receiver;
    let runtime = match runtime_factory() {
        Ok(runtime) => runtime,
        Err(error) => {
            let _ = ready.send(Err(error));
            return;
        }
    };
    let local = LocalSet::new();
    if ready
        .send(Ok(Ready {
            thread: thread::current().id(),
            driver: runtime.handle().clone(),
            affinity_error,
        }))
        .is_err()
    {
        return;
    }
    local.block_on(&runtime, run_commands(&mut receiver, &stopped));
    drop(local);
    drop(runtime);
}

// Receiving in small batches must not reset the cooperative yield budget.
const COMMAND_BATCH: usize = 64;
const RECEIVE_LIMIT: usize = 8;

async fn run_commands(
    receiver: &mut UnboundedReceiver<Box<dyn Command>>,
    stopped: &CancellationToken,
) {
    let mut commands = Vec::with_capacity(RECEIVE_LIMIT);
    let mut budget = COMMAND_BATCH;
    'dispatch: loop {
        let count = tokio::select! {biased;
            _ = stopped.cancelled() => break,
            count = receiver.recv_many(&mut commands, RECEIVE_LIMIT.min(budget)) => count,
        };
        if count == 0 {
            break;
        }
        // Stop can race the batch, or a factory may itself request stop.
        // Dropping Drain also cancels every remaining command on this thread.
        for command in commands.drain(..) {
            if stopped.is_cancelled() {
                break 'dispatch;
            }
            command.run();
        }
        budget -= count;
        if budget == 0 {
            budget = COMMAND_BATCH;
            tokio::task::yield_now().await;
        }
    }
    receiver.close();
    // Undispatched commands are cancelled on their owning thread.
    while let Ok(command) = receiver.try_recv() {
        drop(command);
    }
}
