use super::listener::{PortBudget, PortPermit, TcpIncoming, listen_managed};
use crate::context::{Context, ExceptionHandler, retire_exception_handler};
use crate::error::retain_failure;
use crate::task::ActiveTasks;
use crate::{ContextId, Result, TaskAbortHandle, TaskId, VertxError};
use std::cell::RefCell;
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::ops::AsyncFn;
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant};
use tokio::io::{self, AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tokio_util::task::{TaskTracker, task_tracker::TaskTrackerToken};

/// Configuration for a managed TCP service.
#[derive(Clone)]
#[must_use]
pub struct TcpServerOptions {
    max_connections_per_address: NonZeroUsize,
    exception_handler: Option<ExceptionHandler>,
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

    /// Reports failures of the service's accept loop and connection tasks.
    /// The service hook takes precedence over deployment and instance hooks.
    /// Startup errors are returned by the startup future.
    pub fn with_exception_handler(
        mut self,
        handler: impl Fn(&VertxError) + Send + Sync + 'static,
    ) -> Self {
        let retired = self.exception_handler.replace(Arc::new(handler));
        retire_exception_handler(retired);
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
            .field("has_exception_handler", &self.exception_handler.is_some())
            .finish()
    }
}

impl Default for TcpServerOptions {
    fn default() -> Self {
        Self {
            max_connections_per_address: NonZeroUsize::new(1024).unwrap(),
            exception_handler: None,
        }
    }
}

impl Drop for TcpServerOptions {
    fn drop(&mut self) {
        retire_exception_handler(self.exception_handler.take());
    }
}

/// Borrowed I/O for one managed connection. The serving task owns the socket.
///
/// ```compile_fail
/// use vertx_rs::TcpConnection;
///
/// fn detach(connection: TcpConnection<'_>) {
///     tokio::spawn(async move { drop(connection) });
/// }
/// ```
pub struct TcpConnection<'a> {
    socket: &'a mut TcpStream,
    peer: SocketAddr,
    stop: CancellationToken,
}

impl TcpConnection<'_> {
    /// Returns the remote address recorded on accept.
    pub fn peer_addr(&self) -> SocketAddr {
        self.peer
    }

    /// Returns a read-only signal that the service is draining.
    /// The future can be awaited while using the connection for I/O.
    pub fn stopping(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        self.stop.clone().cancelled_owned()
    }
}

impl AsyncRead for TcpConnection<'_> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.get_mut().socket).poll_read(cx, buf)
    }
}

impl AsyncWrite for TcpConnection<'_> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.get_mut().socket).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.get_mut().socket).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.get_mut().socket).poll_shutdown(cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.socket.is_write_vectored()
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.get_mut().socket).poll_write_vectored(cx, bufs)
    }
}

/// A handle to a managed TCP service. Dropping a handle detaches it.
#[derive(Clone)]
pub struct TcpServer {
    control: Arc<Control>,
}

impl TcpServer {
    pub(crate) fn request_stop(&self) {
        self.control.stop.cancel();
    }

    pub(crate) fn instance_id(&self) -> u64 {
        self.control.instance_id
    }

    pub(crate) fn task_id(&self) -> TaskId {
        self.control.task_id
    }

    pub(crate) fn request_instance_drain(&self, deadline: Instant, grace: Duration) {
        self.control.drain.send_if_modified(|pending| {
            if pending.is_some_and(|drain| drain.deadline <= deadline) {
                return false;
            }
            *pending = Some(Drain { deadline, grace });
            true
        });
        self.control.stop.cancel();
    }

    pub(crate) fn force_at_deadline(&self) {
        if self.control.record_drain_timeout() {
            self.control.force.cancel();
        }
    }

    /// Returns the bound address, including any OS-assigned port.
    pub fn local_addr(&self) -> SocketAddr {
        self.control.addr
    }

    /// Stops accepting and asks in-flight connections to finish without waiting.
    /// The first successful request sets the drain deadline. Instance shutdown
    /// can shorten it. This can be called in the service's owning Context.
    /// Await cleanup with [`Self::wait_closed`] from another Context or outside
    /// the runtime.
    ///
    /// Returns [`VertxError::InvalidOptions`] if the initial deadline cannot be
    /// represented. A zero grace requests immediate cancellation of remaining work.
    pub fn request_shutdown(&self, grace: Duration) -> Result<()> {
        self.control.request_shutdown(grace)
    }

    /// Requests shutdown and waits for actual cleanup, as in [`Self::wait_closed`].
    /// The grace period sets the drain deadline. Use an outer timeout to limit
    /// the caller's wait. Dropping the waiter leaves cleanup running.
    pub async fn shutdown(&self, grace: Duration) -> Result<()> {
        self.check_waiter()?;
        self.request_shutdown(grace)?;
        self.wait().await
    }

    /// Waits for the listener registration and the connections to be cleaned up.
    /// Returns the recorded outcome, including a terminal accept error or
    /// [`VertxError::TcpDrainTimeout`] if the service reached its drain deadline.
    /// Individual connection failures are reported through exception hooks.
    /// Waiting in the owning Context returns [`VertxError::WouldDeadlock`].
    pub async fn wait_closed(&self) -> Result<()> {
        self.check_waiter()?;
        self.wait().await
    }

    pub(crate) async fn wait(&self) -> Result<()> {
        let mut result = self.control.done.subscribe();
        loop {
            if let Some(outcome) = result.borrow().as_ref() {
                return outcome.clone();
            }
            result
                .changed()
                .await
                .map_err(|_| VertxError::VertxClosed)?;
        }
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
        mut options: TcpServerOptions,
        handler: F,
    ) -> Result<TcpServer>
    where
        F: for<'a> AsyncFn(TcpConnection<'a>) -> Result<()> + 'static,
    {
        let (incoming, budget) =
            listen_managed(self, addr, options.max_connections_per_address()).await?;
        let task_id = TaskId::next();
        let control = Arc::new(Control {
            addr: incoming.local_addr(),
            owner: self.id(),
            instance_id: self.diagnostics().instance,
            task_id,
            drain: watch::channel(None).0,
            stop: CancellationToken::new(),
            force: CancellationToken::new(),
            completion: Mutex::new(Completion::Pending),
            done: watch::channel(None).0,
        });
        let task = ServerTask {
            incoming: Some(incoming),
            handler: Rc::new(handler),
            exception_handler: options.exception_handler.clone(),
            connections: TaskTracker::new(),
            state: Rc::new(ServerState {
                control: control.clone(),
                children: RefCell::default(),
                outcome: RefCell::new(Ok(())),
            }),
        };
        self.spawn_local_with_id(
            task_id,
            options.exception_handler.take(),
            run_server(self.clone(), task, budget),
        )?;
        Ok(TcpServer { control })
    }
}

struct ConnectionPermit {
    _port: PortPermit,
    _tracked: TaskTrackerToken,
    registration: Option<ConnectionRegistration>,
    _state: Rc<ServerState>,
}

struct ConnectionRegistration {
    state: Weak<ServerState>,
    id: TaskId,
}

impl Drop for ConnectionRegistration {
    fn drop(&mut self) {
        if let Some(state) = self.state.upgrade() {
            let handle = state.children.borrow_mut().remove(self.id);
            drop(handle);
        }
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
    fn request_shutdown(&self, grace: Duration) -> Result<()> {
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

    // Record a deadline before signalling force, even if the owning scope
    // aborts the server driver before it can poll again.
    fn record_drain_timeout(&self) -> bool {
        let mut completion = self.completion.lock().unwrap();
        if matches!(*completion, Completion::Finished) {
            return false;
        }
        let drain = self.drain.borrow().expect("a deadline requires a drain");
        *completion = Completion::TimedOut(drain);
        true
    }

    fn finish(&self, mut outcome: Result<()>) {
        let completion =
            std::mem::replace(&mut *self.completion.lock().unwrap(), Completion::Finished);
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
        self.done.send_replace(Some(outcome));
    }
}

// The accept loop and connection tasks run on this server's EventLoop. A
// cross-thread shutdown can signal the loop through Control.
struct ServerState {
    control: Arc<Control>,
    children: RefCell<ActiveTasks>,
    outcome: RefCell<Result<()>>,
}

impl ServerState {
    fn register(self: &Rc<Self>, id: TaskId) -> Option<ConnectionRegistration> {
        if self.control.stop.is_cancelled() || self.control.drain.borrow().is_some() {
            return None;
        }
        self.children.borrow_mut().register(id);
        Some(ConnectionRegistration {
            state: Rc::downgrade(self),
            id,
        })
    }

    fn attach(&self, id: TaskId, task: TaskAbortHandle) {
        let abort = self.children.borrow_mut().attach(id, &task);
        if abort {
            task.abort();
        }
    }

    fn abort_connections(&self) {
        let children = self.children.borrow_mut().take_abort_handles();
        for child in children {
            child.abort();
        }
    }
}

impl Drop for ServerState {
    fn drop(&mut self) {
        self.control.finish(self.outcome.get_mut().clone());
    }
}

struct ServerTask<F> {
    incoming: Option<TcpIncoming>,
    handler: Rc<F>,
    exception_handler: Option<ExceptionHandler>,
    connections: TaskTracker,
    state: Rc<ServerState>,
}

struct ConnectionTask<F> {
    handler: Rc<F>,
    accepted: Accepted,
    stop: CancellationToken,
}

// The socket must drop before the capacity and completion guards.
struct Accepted {
    socket: TcpStream,
    peer: SocketAddr,
    _permit: ConnectionPermit,
}

async fn handle<F>(mut task: ConnectionTask<F>) -> Result<()>
where
    F: for<'a> AsyncFn(TcpConnection<'a>) -> Result<()>,
{
    (task.handler)(TcpConnection {
        socket: &mut task.accepted.socket,
        peer: task.accepted.peer,
        stop: task.stop.clone(),
    })
    .await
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

    let listener_closed = task.incoming.take().unwrap().unregister();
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
                control.record_drain_timeout();
                break;
            }
        }
    }
    task.state.abort_connections();
    cleaned.await;
    outcome
}

async fn accept_connections<F>(
    ctx: &Context,
    task: &mut ServerTask<F>,
    budget: Arc<PortBudget>,
) -> Result<()>
where
    F: for<'a> AsyncFn(TcpConnection<'a>) -> Result<()> + 'static,
{
    let control = &task.state.control;
    let incoming = task.incoming.as_mut().unwrap();
    loop {
        let accepted = tokio::select! {
            biased;
            _ = control.stop.cancelled() => return Ok(()),
            _ = ctx.scope().cancel.cancelled() => return Ok(()),
            accepted = async {
                let permit = ConnectionPermit {
                    _port: budget.acquire().await,
                    _tracked: task.connections.token(),
                    registration: None,
                    _state: task.state.clone(),
                };
                let (socket, peer) = incoming.accept().await?;
                Ok(Accepted { socket, peer, _permit: permit })
            } => accepted,
        };
        let mut accepted = match accepted {
            Err(VertxError::TcpIo {
                operation: "accept",
                kind: io::ErrorKind::Interrupted | io::ErrorKind::ConnectionAborted,
                ..
            }) => {
                tokio::task::yield_now().await;
                continue;
            }
            other => other?,
        };
        // Commit admission before handing the connection to a managed task.
        let id = TaskId::next();
        let Some(registration) = task.state.register(id) else {
            return Ok(());
        };
        accepted._permit.registration = Some(registration);
        let connection = ctx.spawn_local_with_id(
            id,
            task.exception_handler.clone(),
            handle(ConnectionTask {
                handler: task.handler.clone(),
                accepted,
                stop: control.stop.child_token(),
            }),
        )?;
        task.state.attach(id, connection.abort_handle());
    }
}

#[cfg(test)]
mod tests {
    use super::{Context, Instant, TcpConnection, TcpServerOptions, VertxError};
    use crate::Vertx;
    use std::future::pending;
    use std::net::Ipv4Addr;
    use std::time::Duration;
    use tokio::net::TcpStream;
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn service_applies_a_shorter_instance_deadline_on_its_own_loop() {
        let vx = Vertx::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .build()
            .unwrap();
        let (events, mut connection) = mpsc::unbounded_channel();
        let server = vx
            .serve_tcp(
                (Ipv4Addr::LOCALHOST, 0).into(),
                TcpServerOptions::default(),
                async move |socket: TcpConnection<'_>| {
                    events.send(()).unwrap();
                    socket.stopping().await;
                    events.send(()).unwrap();
                    pending().await
                },
            )
            .await
            .unwrap();
        let _client = TcpStream::connect(server.local_addr()).await.unwrap();
        let limit = Duration::from_secs(2);
        tokio::time::timeout(limit, connection.recv())
            .await
            .unwrap()
            .unwrap();
        server.request_shutdown(Duration::from_secs(30)).unwrap();
        tokio::time::timeout(limit, connection.recv())
            .await
            .unwrap()
            .unwrap();

        // Deliver the instance deadline without running its coordinator.
        let grace = Duration::from_millis(20);
        server.request_instance_drain(Instant::now() + grace, grace);
        assert!(matches!(
            tokio::time::timeout(limit, server.wait_closed()).await.unwrap(),
            Err(VertxError::TcpDrainTimeout { grace: actual, .. }) if actual == grace
        ));
        vx.close().await.unwrap();
    }

    #[tokio::test]
    async fn terminal_accept_failure_is_reported_and_retained_after_listener_cleanup() {
        let vx = Vertx::builder()
            .event_loop_threads(1)
            .worker_threads(1)
            .build()
            .unwrap();
        let (reported, mut errors) = mpsc::unbounded_channel();
        let instance_reports = reported.clone();
        vx.set_exception_handler(move |error| {
            instance_reports.send(("instance", error.clone())).unwrap();
        })
        .unwrap();
        let options = TcpServerOptions::default().with_exception_handler(move |error| {
            reported.send(("service", error.clone())).unwrap();
        });
        let server = vx
            .run_on_context(move |_| async move {
                let ctx = Context::current().unwrap();
                let server = ctx
                    .serve_tcp((Ipv4Addr::LOCALHOST, 0).into(), options, async |_| Ok(()))
                    .await?;
                // Set the failure in the same poll, before the queued accept task runs.
                ctx.tcp_listeners().fail_first_accept(server.local_addr());
                Ok(server)
            })
            .unwrap()
            .await
            .unwrap();
        let addr = server.local_addr();
        let deadline = Duration::from_secs(2);
        assert!(
            matches!(tokio::time::timeout(deadline, server.wait_closed()).await.unwrap(),
            Err(VertxError::TcpIo { operation: "accept", addr: failed_addr, .. }) if failed_addr == addr)
        );
        assert!(
            matches!(tokio::time::timeout(deadline, errors.recv()).await.unwrap(),
            Some(("service", VertxError::TcpIo { operation: "accept", addr: failed_addr, .. })) if failed_addr == addr)
        );
        drop(std::net::TcpListener::bind(addr).unwrap());
        vx.request_shutdown(&[server.clone(), server], deadline)
            .unwrap();
        assert!(
            matches!(vx.wait_closed().await, Err(VertxError::CleanupFailed(failures))
            if matches!(failures.as_slice(), [VertxError::TcpIo { operation: "accept", addr: failed_addr, .. }] if *failed_addr == addr))
        );
        assert!(matches!(
            errors.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        ));
    }
}
