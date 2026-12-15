//! Service startup, drain deadlines and shutdown completion.
mod connections;

use super::budget::PortBudget;
use super::listener::{TcpListener, listen_managed};
use crate::context::Context;
use crate::error::retain_failure;
use crate::task::{wait_for_completion, wait_with_context_check};
use crate::{ContextId, Result, TaskId, VertxError};
pub use connections::TcpConnection;
use connections::{ServerState, accept_connections};
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::ops::AsyncFn;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

/// Configuration for a managed TCP service.
#[derive(Clone)]
#[must_use]
pub struct TcpServerOptions {
    max_connections_per_address: NonZeroUsize,
}

impl TcpServerOptions {
    /// Connection admission budget shared by managed services on the address.
    pub fn max_connections_per_address(&self) -> NonZeroUsize {
        self.max_connections_per_address
    }

    /// Sets the budget. Services listening on the same address use the same limit.
    pub fn with_max_connections_per_address(mut self, max_connections: NonZeroUsize) -> Self {
        self.max_connections_per_address = max_connections;
        self
    }
}

impl fmt::Debug for TcpServerOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TcpServerOptions")
            .field(
                "max_connections_per_address",
                &self.max_connections_per_address,
            )
            .finish()
    }
}

const DEFAULT_MAX_CONNECTIONS: NonZeroUsize =
    NonZeroUsize::new(1024).expect("the default connection limit must be positive");

impl Default for TcpServerOptions {
    fn default() -> Self {
        Self {
            max_connections_per_address: DEFAULT_MAX_CONNECTIONS,
        }
    }
}

/// A handle to a managed TCP service. Dropping a handle detaches it.
#[derive(Clone)]
pub struct TcpServer {
    control: Arc<Control>,
}

impl TcpServer {
    pub(crate) fn signal_stop(&self) {
        self.control.stop.cancel();
    }

    pub(crate) fn instance_id(&self) -> u64 {
        self.control.instance_id
    }

    pub(crate) fn task_id(&self) -> TaskId {
        self.control.task_id
    }

    pub(crate) fn request_instance_drain(&self, deadline: Instant, grace: Duration) {
        self.control.request_instance_drain(deadline, grace);
    }

    pub(crate) fn force_at_deadline(&self) {
        self.control.expire_drain();
    }

    /// Returns the bound address, including any OS-assigned port.
    pub fn local_addr(&self) -> SocketAddr {
        self.control.addr
    }

    /// Immediately starts a drain. A zero grace requests immediate cancellation.
    pub fn begin_close(&self, grace: Duration) -> Result<()> {
        self.control.begin_close(grace)
    }

    /// Starts draining on first poll, then waits for cleanup.
    pub fn close(
        &self,
        grace: Duration,
    ) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        let server = self.clone();
        async move {
            server.check_waiter()?;
            server.begin_close(grace)?;
            server.wait_closed().await
        }
    }

    /// Observes the cleanup of the listener registration and connections.
    /// Returns the recorded outcome, including a terminal accept error or
    /// [`VertxError::TcpDrainTimeout`] if the service reached its drain deadline.
    /// Individual connection failures go to the owning Context's exception handler.
    /// Waiting in the owning Context returns [`VertxError::WouldDeadlock`].
    pub fn wait_closed(&self) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
        let server = self.clone();
        async move { wait_with_context_check(|| server.check_waiter(), server.wait()).await }
    }

    pub(crate) async fn wait(&self) -> Result<()> {
        wait_for_completion(self.control.done.subscribe(), || VertxError::VertxClosed).await
    }

    fn check_waiter(&self) -> Result<()> {
        if Context::current().is_some_and(|ctx| ctx.id() == self.control.owner) {
            Err(VertxError::WouldDeadlock)
        } else {
            Ok(())
        }
    }
}

impl Context {
    /// Starts a TCP service on this ordinary Verticle's EventLoop.
    ///
    /// The async handler may capture non-Send state and borrows each connection.
    /// Services on the same address share one connection limit. The owning
    /// scope tracks the service and every connection task.
    pub(crate) async fn serve_tcp<F>(
        &self,
        addr: SocketAddr,
        options: TcpServerOptions,
        handler: F,
    ) -> Result<TcpServer>
    where
        F: for<'a> AsyncFn(TcpConnection<'a>) -> Result<()> + 'static,
    {
        let (incoming, budget) =
            listen_managed(self, addr, options.max_connections_per_address()).await?;
        let control = Arc::new(Control::new(
            self.id(),
            incoming.local_addr(),
            self.diagnostics().instance,
        ));
        let task = ServerTask {
            incoming,
            handler: Rc::new(handler),
            connections: TaskTracker::new(),
            state: Rc::new(ServerState::new(control.clone())),
        };
        self.spawn_local_with_id(
            control.task_id,
            crate::context::ErrorSource::Tcp,
            run_server(self.clone(), task, budget),
        )?;
        Ok(TcpServer { control })
    }
}

struct Control {
    owner: ContextId,
    addr: SocketAddr,
    instance_id: u64,
    task_id: TaskId,
    drain: watch::Sender<Option<Drain>>,
    stop: CancellationToken,
    force: CancellationToken,
    completion: Mutex<Completion>,
    done: watch::Sender<Option<Result<()>>>,
}

#[derive(Clone, Copy)]
struct Drain {
    deadline: Instant,
    grace: Duration,
}

enum Completion {
    Pending,
    TimedOut(Drain),
    Finished,
}

impl Control {
    fn new(owner: ContextId, addr: SocketAddr, instance_id: u64) -> Self {
        Self {
            owner,
            addr,
            instance_id,
            task_id: TaskId::next(),
            drain: watch::channel(None).0,
            stop: CancellationToken::new(),
            force: CancellationToken::new(),
            completion: Mutex::new(Completion::Pending),
            done: watch::channel(None).0,
        }
    }

    fn begin_close(&self, grace: Duration) -> Result<()> {
        if self.drain.borrow().is_none() {
            let deadline = Instant::now().checked_add(grace).ok_or_else(|| {
                VertxError::InvalidOptions("TCP shutdown deadline is out of range".into())
            })?;
            self.drain.send_if_modified(|pending| {
                if pending.is_some() {
                    return false;
                }
                *pending = Some(Drain { deadline, grace });
                true
            });
        }
        self.stop.cancel();
        Ok(())
    }

    fn request_instance_drain(&self, deadline: Instant, grace: Duration) {
        self.drain.send_if_modified(|pending| {
            if pending.is_some_and(|drain| drain.deadline <= deadline) {
                return false;
            }
            *pending = Some(Drain { deadline, grace });
            true
        });
        self.stop.cancel();
    }

    // Record a deadline before signalling force, even if the owning scope
    // aborts the server driver before it can poll again.
    fn expire_drain(&self) {
        let mut completion = self
            .completion
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if matches!(*completion, Completion::Finished) {
            return;
        }
        let drain = self.drain.borrow().expect("a deadline requires a drain");
        *completion = Completion::TimedOut(drain);
        drop(completion);
        self.force.cancel();
    }

    fn finish(&self, mut outcome: Result<()>) {
        let completion = std::mem::replace(
            &mut *self
                .completion
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            Completion::Finished,
        );
        if let Completion::TimedOut(drain) = completion {
            retain_failure(
                &mut outcome,
                VertxError::TcpDrainTimeout {
                    addr: self.addr,
                    task_id: self.task_id,
                    grace: drain.grace,
                },
            );
        }
        if self.completion.is_poisoned() {
            retain_failure(
                &mut outcome,
                VertxError::LockPoisoned {
                    component: "tcp_server_completion",
                },
            );
        }
        self.done.send_replace(Some(outcome));
    }
}

struct ServerTask<F> {
    incoming: TcpListener,
    handler: Rc<F>,
    connections: TaskTracker,
    state: Rc<ServerState>,
}

async fn run_server<F>(ctx: Context, mut task: ServerTask<F>, budget: Arc<PortBudget>) -> Result<()>
where
    F: for<'a> AsyncFn(TcpConnection<'a>) -> Result<()> + 'static,
{
    let outcome = accept_connections(&ctx, &mut task, budget).await;
    let outcome = match outcome {
        Err(VertxError::VertxClosed) => Ok(()),
        Err(error) if ctx.is_expected_cancellation(&error) => Ok(()),
        outcome => outcome,
    };
    *task.state.outcome.borrow_mut() = outcome.clone();

    let listener_closed = task.incoming.unregister();
    drop(task.incoming);
    let control = &task.state.control;
    control.stop.cancel();
    task.connections.close();
    let cleaned = async {
        if let Some(closed) = listener_closed {
            closed.cancelled().await;
        }
        task.connections.wait().await;
    };
    let mut cleaned = std::pin::pin!(cleaned);
    let mut deadlines = control.drain.subscribe();
    loop {
        let Some(drain) = *deadlines.borrow_and_update() else {
            break;
        };
        tokio::select! {
            biased;
            _ = cleaned.as_mut() => return outcome,
            _ = control.force.cancelled() => break,
            _ = ctx.scope().cancel.cancelled() => break,
            // An instance shutdown can shorten a drain already in progress.
            changed = deadlines.changed() => {
                changed.expect("the server owns the deadline sender");
            }
            _ = tokio::time::sleep_until(tokio::time::Instant::from_std(drain.deadline)) => {
                control.expire_drain();
                break;
            }
        }
    }
    task.state.abort_connections();
    cleaned.await;
    outcome
}

#[cfg(test)]
mod tests;
