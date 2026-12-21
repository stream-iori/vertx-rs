use super::budget::{PortBudget, PortBudgets};
use crate::context::Context;
use crate::scope::{
    InstanceAdmission, ResourceId, ResourceOwner, ResourceRegistration, ScopeOwner, WorkScope,
};
use crate::{Result, VertxError};
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::future::poll_fn;
use std::io;
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context as TaskContext, Poll};
use tokio::net::{TcpListener as TokioTcpListener, TcpSocket, TcpStream};
use tokio::sync::Mutex as AsyncMutex;
use tokio_util::sync::CancellationToken;
use tokio_util::task::task_tracker::TaskTrackerToken;

/// A scope's registration on a shared TCP listener.
///
/// Dropping it unregisters this scope from the address. An accepted
/// stream belongs to its caller and can be owned by a managed task.
/// Keeping this handle does not keep the owning executors alive.
///
/// ```compile_fail,E0277
/// use vertx_rs::net::TcpListener;
///
/// fn require_send<T: Send>() {}
/// require_send::<TcpListener>();
/// ```
pub struct TcpListener {
    owner: ResourceOwner,
    instance_admission: InstanceAdmission,
    cancel: CancellationToken,
    registration: ListenerRegistration,
    turn: Arc<AsyncMutex<()>>,
    _local: PhantomData<Rc<()>>,
}

impl Context {
    /// Listens on an address shared by deployments in this Vertx instance.
    ///
    /// Call this from this exact Context on its assigned EventLoop.
    /// A live Worker Context or a different Context returns
    /// [`VertxError::ContextMismatch`]. Registering twice in one deployment
    /// on the same address returns [`VertxError::InvalidOptions`].
    /// Port zero shares an ephemeral listener between members of one batch.
    pub(crate) async fn listen_tcp(&self, addr: SocketAddr) -> Result<TcpListener> {
        let (incoming, _) = open_tcp(self, addr, ListenMode::Raw).await?;
        Ok(incoming)
    }
}

pub(super) async fn listen_managed(
    ctx: &Context,
    addr: SocketAddr,
    max_connections: NonZeroUsize,
) -> Result<(TcpListener, Arc<PortBudget>)> {
    let (incoming, budget) = open_tcp(ctx, addr, ListenMode::Managed(max_connections)).await?;
    Ok((
        incoming,
        budget.expect("managed listener has a connection budget"),
    ))
}

async fn open_tcp(
    ctx: &Context,
    addr: SocketAddr,
    mode: ListenMode,
) -> Result<(TcpListener, Option<Arc<PortBudget>>)> {
    ctx.ensure_current_event_loop_context()?;
    ctx.scope().instance_admission().ensure_open_for_ingress()?;
    if let ListenMode::Managed(limit) = mode {
        PortBudget::validate_limit(limit)?;
    }
    tokio::select! {
        biased;
        _ = ctx.scope().cancel.cancelled() => Err(stopped(ctx)),
        incoming = ctx.tcp_listeners().listen(ctx, addr, mode) => incoming,
    }
}

impl TcpListener {
    /// Returns the bound address, including the OS-assigned port.
    pub fn local_addr(&self) -> SocketAddr {
        self.registration.addr
    }

    /// Receives the next connection in order of waiting calls.
    ///
    /// Poll this future in the owning Context and EventLoop. Cancelling this
    /// call gives up its position in line. The registration can accept again.
    /// If nobody is waiting, connections stay in the OS backlog.
    pub async fn accept(&mut self) -> Result<(TcpStream, SocketAddr)> {
        self.scope()?.ensure_open()?;
        self.check_context()?;
        let accept = async {
            let _turn = self.turn.lock().await;
            let accepted = poll_fn(|cx| {
                // Keep the listener alive only while this poll can use it.
                self.registered_listener()?.poll_accept(cx)
            })
            .await?;
            // The OS may have accepted a connection while shutdown closed admission.
            self.registered_listener()?;
            Ok(accepted)
        };
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => Err(self.stopped()),
            accepted = accept => accepted,
        }
    }

    fn scope(&self) -> Result<Arc<WorkScope>> {
        if self.instance_admission.is_closed() {
            return Err(VertxError::VertxClosed);
        }
        self.owner.scope()
    }

    fn check_context(&self) -> Result<()> {
        if Context::current()
            .is_some_and(|ctx| ctx.id() == self.owner.context_id && ctx.is_on_event_loop())
        {
            return Ok(());
        }
        Err(VertxError::ContextMismatch)
    }

    fn stopped(&self) -> VertxError {
        if self.instance_admission.is_closed() {
            VertxError::VertxClosed
        } else {
            self.owner.terminated()
        }
    }

    fn registered_listener(&self) -> Result<Arc<BoundListener>> {
        let scope = self.scope()?;
        let registration = &self.registration;
        let registry = registration
            .registry
            .upgrade()
            .ok_or_else(|| self.stopped())?;
        scope.with_admission(|_| {
            self.check_context()?;
            let state = registry.lock().map_err(|_| VertxError::LockPoisoned {
                component: "tcp_listeners",
            })?;
            if state.closed {
                return Err(VertxError::VertxClosed);
            }
            match state.entries.get(&registration.addr) {
                Some(Slot::Open(open))
                    if open
                        .members
                        .get(&registration.owner)
                        .is_some_and(|member| member.id == registration.id) =>
                {
                    Ok(open.bound.clone())
                }
                _ => Err(self.owner.terminated()),
            }
        })
    }

    pub(super) fn unregister(&self) -> Option<CancellationToken> {
        let done = self.registration.unregister();
        self.owner.forget_resource(self.registration.id);
        done
    }
}

impl Drop for TcpListener {
    fn drop(&mut self) {
        self.unregister();
    }
}

#[derive(Default)]
pub(crate) struct TcpListeners {
    state: Arc<Mutex<State>>,
    binding: AsyncMutex<()>,
}

#[derive(Default)]
struct State {
    closed: bool,
    entries: HashMap<SocketAddr, Slot>,
    budgets: PortBudgets,
}

enum Slot {
    Open(OpenListener),
    Closing {
        done: CancellationToken,
        tracked: TaskTrackerToken,
        id: ResourceId,
    },
}

struct OpenListener {
    bound: Arc<BoundListener>,
    members: HashMap<ScopeOwner, Member>,
    budget: Option<Arc<PortBudget>>,
}

#[derive(Clone, Copy)]
enum ListenMode {
    Raw,
    Managed(NonZeroUsize),
}

impl ListenMode {
    fn check_compatible(self, addr: SocketAddr, budget: Option<&PortBudget>) -> Result<()> {
        if budget.map(|budget| budget.limit) != self.connection_limit() {
            return Err(VertxError::InvalidOptions(format!(
                "incompatible TCP listener options for {addr}"
            )));
        }
        Ok(())
    }

    fn connection_limit(self) -> Option<NonZeroUsize> {
        match self {
            Self::Raw => None,
            Self::Managed(limit) => Some(limit),
        }
    }
}

struct Member {
    group_id: Option<ResourceId>,
    ephemeral: bool,
    id: ResourceId,
    tracked: TaskTrackerToken,
}

#[derive(Clone)]
pub(crate) struct ListenerRegistration {
    registry: Weak<Mutex<State>>,
    addr: SocketAddr,
    owner: ScopeOwner,
    id: ResourceId,
}

struct BoundListener {
    addr: SocketAddr,
    socket: Option<TokioTcpListener>,
    turn: Arc<AsyncMutex<()>>,
    registry: Weak<Mutex<State>>,
    #[cfg(test)]
    fail_accept: std::sync::atomic::AtomicBool,
}

impl BoundListener {
    fn poll_accept(&self, cx: &mut TaskContext<'_>) -> Poll<Result<(TcpStream, SocketAddr)>> {
        #[cfg(test)]
        if self
            .fail_accept
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            return Poll::Ready(Err(io_error(
                "accept",
                self.addr,
                io::Error::other("injected accept failure"),
            )));
        }
        self.socket
            .as_ref()
            .expect("registered listener has a socket")
            .poll_accept(cx)
            .map_err(|error| io_error("accept", self.addr, error))
    }
}

impl Drop for BoundListener {
    fn drop(&mut self) {
        drop(self.socket.take());
        if let Some(registry) = self.registry.upgrade() {
            let slot = registry
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .entries
                .remove(&self.addr);
            if let Some(Slot::Closing { done, tracked, .. }) = slot {
                done.cancel();
                drop(tracked);
            }
        }
    }
}

enum Registration {
    Ready {
        registration: ListenerRegistration,
        turn: Arc<AsyncMutex<()>>,
        budget: Option<Arc<PortBudget>>,
    },
    Unbound,
    Closing(CancellationToken),
}

impl State {
    // Pair repeated zero-port requests in registration order. A member can
    // join each live listener only once. Fixed-address joins never seed a group.
    fn group_listener(
        &self,
        group_id: ResourceId,
        owner: ScopeOwner,
        requested: SocketAddr,
    ) -> Option<SocketAddr> {
        self.entries
            .iter()
            .filter_map(|(&addr, slot)| {
                let Slot::Open(open) = slot else {
                    return None;
                };
                let mut host = addr;
                host.set_port(0);
                if host != requested || open.members.contains_key(&owner) {
                    return None;
                }
                open.members
                    .values()
                    .filter(|member| member.group_id == Some(group_id) && member.ephemeral)
                    .map(|member| (member.id.0, addr))
                    .min()
            })
            .min()
            .map(|(_, addr)| addr)
    }
}

impl TcpListeners {
    pub(crate) fn group_addrs(&self, group_id: ResourceId) -> Result<Vec<SocketAddr>> {
        let state = self.state.lock().map_err(|_| VertxError::LockPoisoned {
            component: "tcp_listeners",
        })?;
        let mut addrs: Vec<_> = state
            .entries
            .iter()
            .filter_map(|(&addr, slot)| {
                let Slot::Open(open) = slot else {
                    return None;
                };
                open.members
                    .values()
                    .any(|member| member.group_id == Some(group_id))
                    .then_some(addr)
            })
            .collect();
        drop(state);
        addrs.sort_unstable();
        Ok(addrs)
    }

    async fn listen(
        &self,
        ctx: &Context,
        requested: SocketAddr,
        mode: ListenMode,
    ) -> Result<(TcpListener, Option<Arc<PortBudget>>)> {
        loop {
            let binding = self.binding.lock().await;
            ctx.ensure_current_event_loop_context()?;
            let registration = if requested.port() == 0 && ctx.group_id().is_none() {
                Registration::Unbound
            } else {
                self.register(ctx, requested, mode, None)?
            };
            let registration = match registration {
                Registration::Unbound => {
                    let socket = match mode {
                        ListenMode::Raw => TokioTcpListener::bind(requested).await,
                        ListenMode::Managed(_) => bind_managed(requested),
                    }
                    .map_err(|error| io_error("bind", requested, error))?;
                    let addr = socket
                        .local_addr()
                        .map_err(|error| io_error("bind", requested, error))?;
                    self.register(ctx, requested, mode, Some((addr, socket)))?
                }
                registration => registration,
            };
            drop(binding);
            match registration {
                Registration::Ready {
                    registration,
                    turn,
                    budget,
                } => {
                    let incoming = TcpListener {
                        owner: ResourceOwner::new(ctx.id(), ctx.scope()),
                        instance_admission: ctx.scope().instance_admission().clone(),
                        cancel: ctx.scope().cancel.clone(),
                        registration,
                        turn,
                        _local: PhantomData,
                    };
                    return Ok((incoming, budget));
                }
                Registration::Closing(done) => done.cancelled().await,
                Registration::Unbound => unreachable!("listener was just bound"),
            }
        }
    }

    fn register(
        &self,
        ctx: &Context,
        requested: SocketAddr,
        mode: ListenMode,
        mut socket: Option<(SocketAddr, TokioTcpListener)>,
    ) -> Result<Registration> {
        ctx.ensure_current_event_loop_context()?;
        let scope = ctx.scope();
        scope.with_admission(|mut admission| {
            let mut state = self.state.lock().map_err(|_| VertxError::LockPoisoned {
                component: "tcp_listeners",
            })?;
            scope.instance_admission().ensure_open_for_ingress()?;
            if state.closed {
                return Err(VertxError::VertxClosed);
            }
            let ephemeral = requested.port() == 0;
            let addr = match &socket {
                Some((addr, _)) => *addr,
                None if !ephemeral => requested,
                None => {
                    let Some(addr) = ctx
                        .group_id()
                        .and_then(|id| state.group_listener(id, scope.owner, requested))
                    else {
                        return Ok(Registration::Unbound);
                    };
                    addr
                }
            };
            let State {
                entries, budgets, ..
            } = &mut *state;
            // A connection may still own capacity after the last listener closed.
            let mut budget = budgets.retained(addr);
            if let Some(retained) = &budget {
                mode.check_compatible(addr, Some(retained))?;
            }
            let registration = ListenerRegistration {
                registry: Arc::downgrade(&self.state),
                addr,
                owner: scope.owner,
                id: ResourceId::next(),
            };
            let new_member = || Member {
                group_id: ctx.group_id(),
                ephemeral,
                id: registration.id,
                tracked: admission.track(),
            };
            let turn = match entries.entry(addr) {
                Entry::Occupied(entry) => match entry.into_mut() {
                    Slot::Open(open) => {
                        mode.check_compatible(addr, open.budget.as_deref())?;
                        let Entry::Vacant(member) = open.members.entry(scope.owner) else {
                            return Err(VertxError::InvalidOptions(format!(
                                "scope already listens on {addr}"
                            )));
                        };
                        member.insert(new_member());
                        open.bound.turn.clone()
                    }
                    Slot::Closing { done, .. } => return Ok(Registration::Closing(done.clone())),
                },
                Entry::Vacant(entry) => {
                    let Some((_, socket)) = socket.take() else {
                        return Ok(Registration::Unbound);
                    };
                    if budget.is_none() {
                        budget = mode
                            .connection_limit()
                            .map(|limit| budgets.create(addr, limit));
                    }
                    let turn = Arc::new(AsyncMutex::new(()));
                    let bound = Arc::new(BoundListener {
                        addr,
                        socket: Some(socket),
                        turn: turn.clone(),
                        registry: Arc::downgrade(&self.state),
                        #[cfg(test)]
                        fail_accept: Default::default(),
                    });
                    entry.insert(Slot::Open(OpenListener {
                        bound,
                        members: HashMap::from([(scope.owner, new_member())]),
                        budget: budget.clone(),
                    }));
                    turn
                }
            };
            admission.register_resource(
                registration.id,
                ResourceRegistration::Listener(registration.clone()),
            );
            Ok(Registration::Ready {
                registration,
                turn,
                budget,
            })
        })
    }

    pub(crate) fn is_poisoned(&self) -> bool {
        self.state.is_poisoned()
    }

    pub(crate) fn close_admission(&self) {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .closed = true;
    }

    #[cfg(test)]
    pub(super) fn fail_first_accept(&self, addr: SocketAddr) {
        let state = self.state.lock().unwrap();
        let Some(Slot::Open(listener)) = state.entries.get(&addr) else {
            panic!("expected an open listener at {addr}");
        };
        listener
            .bound
            .fail_accept
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

impl ListenerRegistration {
    pub fn unregister(&self) -> Option<CancellationToken> {
        let registry = self.registry.upgrade()?;
        let (member, listener, done) = {
            let mut state = registry
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let slot = state.entries.get_mut(&self.addr)?;
            let Slot::Open(open) = slot else {
                return match slot {
                    Slot::Closing { done, id, .. } if *id == self.id => Some(done.clone()),
                    _ => None,
                };
            };
            let member = match open.members.entry(self.owner) {
                Entry::Occupied(entry) if entry.get().id == self.id => entry.remove(),
                _ => return None,
            };
            if open.members.is_empty() {
                let done = CancellationToken::new();
                let closing = Slot::Closing {
                    done: done.clone(),
                    tracked: member.tracked,
                    id: self.id,
                };
                (None, Some(std::mem::replace(slot, closing)), Some(done))
            } else {
                (Some(member), None, None)
            }
        };
        // A concurrent accept can still hold a reference during its current
        // poll. The last deployment is tracked until the socket actually drops.
        drop((member, listener));
        done
    }
}

fn bind_managed(addr: SocketAddr) -> io::Result<TokioTcpListener> {
    let socket = match addr {
        SocketAddr::V4(_) => TcpSocket::new_v4()?,
        SocketAddr::V6(_) => TcpSocket::new_v6()?,
    };
    #[cfg(unix)]
    socket.set_reuseaddr(true)?;
    socket.bind(addr)?;
    socket.listen(128)
}

fn stopped(ctx: &Context) -> VertxError {
    if ctx.instance_admission_closed() {
        VertxError::VertxClosed
    } else {
        ctx.scope().terminated()
    }
}

#[track_caller]
fn io_error(operation: &'static str, addr: SocketAddr, error: io::Error) -> VertxError {
    VertxError::TcpIo {
        operation,
        addr,
        kind: error.kind(),
        source: error.into(),
        trace: crate::diagnostics::ErrorTrace::capture(),
    }
}

#[cfg(test)]
#[path = "listener/tests.rs"]
mod tests;
