use super::observation::Observations;
use super::queue::{ConsumerTask, QueueClosure, QueueSender, QueueState};
use crate::diagnostics::Diagnostics;
use crate::scope::{InstanceAdmission, ResourceId, WorkScope};
use crate::{ContextId, DeploymentId, Result, VertxError};
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use std::any::{Any, TypeId};
use std::cell::RefCell;
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock, Weak};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

// One entry per thread, holding neither the router nor the mailbox alive.
// The endpoint allocation identifies its generation. Adding another subscriber
// or removing this one revokes the single-subscriber fast path before unlock.
struct LastRoute {
    instance: ResourceId,
    address: Arc<str>,
    protocol: TypeId,
    target: Weak<dyn Any + Send + Sync>,
}

thread_local! {
    static LAST: RefCell<Option<LastRoute>> = const { RefCell::new(None) };
}

struct Subscriber {
    id: ResourceId,
    // Routes share a name index, while the channel keeps its concrete message type.
    sender: Arc<dyn Any + Send + Sync>,
    state: Arc<QueueState>,
}

struct Route {
    protocol: TypeId,
    subscribers: Vec<Subscriber>,
    cursor: usize,
}

impl Subscriber {
    fn sender<M: Send + 'static>(&self, address: &str) -> Result<Arc<QueueSender<M>>> {
        self.sender
            .clone()
            .downcast::<QueueSender<M>>()
            .map_err(|_| VertxError::TypeMismatch(address.into()))
    }

    fn cancel(self) {
        self.state.cancel();
        // Drop the sender here, outside the routing locks.
    }
}

impl Route {
    fn new(protocol: TypeId) -> Self {
        Self {
            protocol,
            subscribers: Vec::new(),
            cursor: 0,
        }
    }

    fn check_protocol(&self, address: &str, protocol: TypeId) -> Result<()> {
        if self.protocol == protocol {
            Ok(())
        } else {
            Err(VertxError::TypeMismatch(address.into()))
        }
    }
}

pub(super) struct Registration<M> {
    pub subscription: SubscriptionRegistration,
    pub rx: mpsc::Receiver<M>,
    pub state: Arc<QueueState>,
}

#[derive(Clone)]
pub(crate) struct SubscriptionRegistration {
    router: Weak<Router>,
    address: Arc<str>,
    pub id: ResourceId,
}

impl SubscriptionRegistration {
    pub fn unregister(&self) {
        self.remove(QueueClosure::Closed);
    }

    pub(super) fn remove(&self, closure: QueueClosure) {
        if let Some(router) = self.router.upgrade() {
            router.unregister(&self.address, self.id, closure);
        }
    }
}

pub(super) struct SubscriptionOwner {
    pub context_id: ContextId,
    pub deployment_id: Option<DeploymentId>,
    pub task: ConsumerTask,
    pub stopping: Arc<std::sync::atomic::AtomicBool>,
}

pub(super) struct Router {
    identity: ResourceId,
    pub(super) diagnostics: Arc<Diagnostics>,
    pub(super) observations: Option<Arc<Observations>>,
    pub(super) reader: std::sync::Mutex<Option<super::MessageObservationReceiver>>,
    routes: DashMap<String, Route>,
    admission: RwLock<()>,
    pub(super) closed: CancellationToken,
    instance_admission: InstanceAdmission,
}

impl Router {
    pub(super) fn new(
        scope: &WorkScope,
        diagnostics: Arc<Diagnostics>,
        tracing: super::MessageObservationMode,
    ) -> Self {
        let (observations, reader) = Observations::channel(tracing, diagnostics.clone());
        Self {
            diagnostics,
            identity: ResourceId::next(),
            observations,
            reader: std::sync::Mutex::new(reader),
            routes: DashMap::new(),
            admission: RwLock::new(()),
            closed: scope.cancel.clone(),
            instance_admission: scope.instance_admission().clone(),
        }
    }

    #[inline]
    pub(super) fn ensure_open(&self) -> Result<()> {
        if self.instance_admission.is_closed() {
            Err(VertxError::VertxClosed)
        } else {
            Ok(())
        }
    }

    pub(super) fn register<M: Send + 'static>(
        self: &Arc<Self>,
        address: &str,
        protocol: TypeId,
        owner: SubscriptionOwner,
        cancel: CancellationToken,
        capacity: usize,
    ) -> Result<Registration<M>> {
        let _admission = self
            .admission
            .read()
            .map_err(|_| VertxError::LockPoisoned {
                component: "event_bus_routes",
            })?;
        self.ensure_open()?;
        let id = ResourceId::next();
        let mut route = self
            .routes
            .entry(address.into())
            .or_insert_with(|| Route::new(protocol));
        route.check_protocol(address, protocol)?;
        let stats = self.diagnostics.register_queue(
            id.0,
            address,
            capacity,
            Some(owner.context_id),
            owner.deployment_id,
        );
        let (sender, rx) = QueueSender::<M>::channel(
            address,
            capacity,
            owner,
            self.instance_admission.clone(),
            cancel,
            stats,
        );
        let state = sender.state.clone();
        match route.subscribers.as_slice() {
            [] => state.sole.store(true, Ordering::Release),
            [only] => only.state.sole.store(false, Ordering::Release),
            _ => {}
        }
        route.subscribers.push(Subscriber {
            id,
            sender: Arc::new(sender),
            state: state.clone(),
        });
        self.diagnostics.consumer(1);
        Ok(Registration {
            subscription: SubscriptionRegistration {
                router: Arc::downgrade(self),
                address: address.into(),
                id,
            },
            rx,
            state,
        })
    }

    fn unregister(&self, address: &str, id: ResourceId, closure: QueueClosure) {
        let removed = {
            let Entry::Occupied(mut entry) = self.routes.entry(address.into()) else {
                return;
            };
            let Some(index) = entry
                .get()
                .subscribers
                .iter()
                .position(|subscriber| subscriber.id == id)
            else {
                return;
            };
            let removed = entry.get_mut().subscribers.remove(index);
            self.mark_removed(&removed, closure);
            self.diagnostics.consumer(-1);
            if let [only] = entry.get().subscribers.as_slice() {
                only.state.sole.store(true, Ordering::Release);
            }
            if entry.get().subscribers.is_empty() {
                entry.remove();
            }
            removed
        };
        // Cancellation and sender Drop can wake code that reenters the router.
        removed.cancel();
    }

    pub(super) fn is_poisoned(&self) -> bool {
        self.admission.is_poisoned()
    }

    pub(super) fn close(&self) {
        self.instance_admission.close();
        self.closed.cancel();
        let removed = {
            let _admission = self
                .admission
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.remove_all()
        };
        for subscriber in removed {
            subscriber.cancel();
        }
    }

    fn remove_all(&self) -> Vec<Subscriber> {
        let mut removed = Vec::new();
        self.routes.retain(|_, route| {
            self.diagnostics
                .consumer(-(route.subscribers.len() as isize));
            for subscriber in route.subscribers.drain(..) {
                self.mark_removed(&subscriber, QueueClosure::Closed);
                removed.push(subscriber);
            }
            false
        });
        removed
    }

    fn mark_removed(&self, subscriber: &Subscriber, closure: QueueClosure) {
        subscriber.state.sole.store(false, Ordering::Release);
        subscriber.state.mark_inactive(closure);
        self.diagnostics.unregister_queue(subscriber.id.0);
    }

    // Binding does not advance the round-robin cursor.
    pub(super) fn bind<M: Send + 'static>(
        &self,
        address: &str,
        protocol: TypeId,
    ) -> Weak<QueueSender<M>> {
        if let Some(route) = self.routes.get(address)
            && route.protocol == protocol
            && let [only] = route.subscribers.as_slice()
            && let Ok(sender) = only.sender(address)
        {
            return Arc::downgrade(&sender);
        }
        Weak::new()
    }

    #[inline]
    pub(super) fn select<M: Send + 'static>(
        &self,
        address: &str,
        protocol: TypeId,
    ) -> Result<Arc<QueueSender<M>>> {
        self.ensure_open()?;
        // Release the TLS borrow before downcasting or dropping a last Arc.
        let cached = LAST
            .try_with(|slot| {
                let slot = slot.borrow();
                let last = slot.as_ref()?;
                if last.instance != self.identity
                    || last.protocol != protocol
                    || &*last.address != address
                {
                    return None;
                }
                last.target.upgrade()
            })
            .ok()
            .flatten();
        if let Some(cached) = cached
            && let Ok(sender) = cached.downcast::<QueueSender<M>>()
            && sender.state.sole.load(Ordering::Acquire)
        {
            return Ok(sender);
        }
        self.lookup(address, protocol)
    }

    fn lookup<M: Send + 'static>(
        &self,
        address: &str,
        protocol: TypeId,
    ) -> Result<Arc<QueueSender<M>>> {
        let mut route = self
            .routes
            .get_mut(address)
            .ok_or_else(|| VertxError::NoConsumer(address.into()))?;
        route.check_protocol(address, protocol)?;
        if let [only] = route.subscribers.as_slice() {
            let sender = only.sender::<M>(address)?;
            let last = LastRoute {
                instance: self.identity,
                address: sender.address.clone(),
                protocol,
                target: Arc::downgrade(&only.sender),
            };
            drop(route);
            let _ = LAST.try_with(|slot| slot.replace(Some(last)));
            return Ok(sender);
        }
        let index = route.cursor % route.subscribers.len();
        route.cursor = route.cursor.wrapping_add(1);
        route.subscribers[index].sender(address)
    }

    pub(super) fn subscribers<M: Send + 'static>(
        &self,
        address: &str,
        protocol: TypeId,
    ) -> Result<Vec<Arc<QueueSender<M>>>> {
        self.ensure_open()?;
        let Some(route) = self.routes.get(address) else {
            return Ok(Vec::new());
        };
        route.check_protocol(address, protocol)?;
        route
            .subscribers
            .iter()
            .map(|subscriber| subscriber.sender(address))
            .collect()
    }
}

#[cfg(test)]
mod tests;
