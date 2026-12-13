//! EventLoop-local connection admission, I/O and task cleanup.
use super::{Control, ServerTask};
use crate::context::Context;
use crate::net::budget::{PortBudget, PortPermit};
use crate::task::{AbortHandle, ActiveTasks};
use crate::{Result, TaskId, VertxError};
use std::cell::RefCell;
use std::net::SocketAddr;
use std::ops::AsyncFn;
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use tokio::io::{self, AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;
use tokio_util::task::task_tracker::TaskTrackerToken;

/// Borrowed I/O for one managed connection. The serving task owns the socket.
///
/// ```compile_fail
/// use vertx_rs::net::TcpConnection;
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
    pub fn wait_for_stop_signal(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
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

// The accept loop and connection tasks run on this server's EventLoop. A
// cross-thread shutdown can signal the loop through Control.
pub(super) struct ServerState {
    pub(super) control: Arc<Control>,
    children: RefCell<ActiveTasks>,
    pub(super) outcome: RefCell<Result<()>>,
}

impl ServerState {
    pub(super) fn new(control: Arc<Control>) -> Self {
        Self {
            control,
            children: RefCell::default(),
            outcome: RefCell::new(Ok(())),
        }
    }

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

    fn attach(&self, id: TaskId, task: AbortHandle) {
        let abort = self.children.borrow_mut().attach(id, &task);
        if abort {
            task.abort();
        }
    }

    pub(super) fn abort_connections(&self) {
        let children = self.children.borrow_mut().take_abort_handles();
        for child in children {
            child.abort();
        }
    }
}

impl Drop for ServerState {
    fn drop(&mut self) {
        // The server task and every connection permit hold this state until
        // their sockets and registrations have been released.
        self.control.finish(self.outcome.get_mut().clone());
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

pub(super) async fn accept_connections<F>(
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
            crate::context::ErrorSource::Tcp,
            handle(ConnectionTask {
                handler: task.handler.clone(),
                accepted,
                stop: control.stop.child_token(),
            }),
        )?;
        task.state.attach(id, connection.abort_handle());
    }
}
