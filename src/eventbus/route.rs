use super::envelope::Queued;
use super::queue::{ConsumerTask, QueueClosure, QueueSender, QueueState};
use crate::diagnostics::Diagnostics;
use crate::scope::{InstanceAdmission, ResourceId, WorkScope};
use crate::{ContextId, DeploymentId, Result, VertxError};
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use std::any::{Any, TypeId};
use std::sync::{Arc, RwLock, Weak};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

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
    pub rx: mpsc::Receiver<Queued<M>>,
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
}

pub(super) struct Router {
    pub(super) diagnostics: Arc<Diagnostics>,
    routes: DashMap<String, Route>,
    admission: RwLock<()>,
    pub(super) closed: CancellationToken,
    instance_admission: InstanceAdmission,
}

impl Router {
    pub(super) fn new(scope: &WorkScope, diagnostics: Arc<Diagnostics>) -> Self {
        Self {
            diagnostics,
            routes: DashMap::new(),
            admission: RwLock::new(()),
            closed: scope.cancel.clone(),
            instance_admission: scope.instance_admission().clone(),
        }
    }

    pub(super) fn ensure_open(&self) -> Result<()> {
        if self.instance_admission.is_closed() || self.closed.is_cancelled() {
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
        let _admission = self.admission.read().unwrap();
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
            owner.task,
            self.closed.clone(),
            cancel,
            stats,
        );
        let state = sender.state.clone();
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
            let Some(index) = entry.get().subscribers.iter().position(|sub| sub.id == id) else {
                return;
            };
            let removed = entry.get_mut().subscribers.remove(index);
            self.mark_removed(&removed, closure);
            self.diagnostics.consumer(-1);
            if entry.get().subscribers.is_empty() {
                entry.remove();
            }
            removed
        };
        // Cancellation and sender Drop can wake code that reenters the router.
        removed.cancel();
    }

    pub(super) fn close(&self) {
        self.closed.cancel();
        let removed = {
            let _admission = self.admission.write().unwrap();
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
            for sub in route.subscribers.drain(..) {
                self.mark_removed(&sub, QueueClosure::Closed);
                removed.push(sub);
            }
            false
        });
        removed
    }

    fn mark_removed(&self, sub: &Subscriber, closure: QueueClosure) {
        sub.state.mark_inactive(closure);
        self.diagnostics.unregister_queue(sub.id.0);
    }

    pub(super) fn select<M: Send + 'static>(
        &self,
        address: &str,
        protocol: TypeId,
    ) -> Result<Arc<QueueSender<M>>> {
        self.ensure_open()?;
        let mut route = self
            .routes
            .get_mut(address)
            .ok_or_else(|| VertxError::NoConsumer(address.into()))?;
        route.check_protocol(address, protocol)?;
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
            .map(|sub| sub.sender(address))
            .collect()
    }
}

#[cfg(test)]
mod tests;
