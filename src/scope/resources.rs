//! Listener and subscription registrations owned by a work scope.
use super::{ScopeOwner, WorkScope};
use crate::eventbus::SubscriptionRegistration;
use crate::net::ListenerRegistration;
use crate::{ContextId, Result, VertxError};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use tokio_util::task::TaskTracker;
use tokio_util::task::task_tracker::TaskTrackerToken;

/// Ownership metadata for a resource that may outlive its execution target.
#[derive(Clone)]
pub(crate) struct ResourceOwner {
    pub context_id: ContextId,
    scope_owner: ScopeOwner,
    scope: Weak<WorkScope>,
}

impl ResourceOwner {
    pub fn new(context_id: ContextId, scope: &Arc<WorkScope>) -> Self {
        Self {
            context_id,
            scope_owner: scope.owner,
            scope: Arc::downgrade(scope),
        }
    }

    pub fn scope(&self) -> Result<Arc<WorkScope>> {
        self.scope.upgrade().ok_or_else(|| self.terminated())
    }

    pub fn terminated(&self) -> VertxError {
        self.scope_owner.terminated()
    }

    pub fn forget_resource(&self, id: ResourceId) {
        if let Some(scope) = self.scope.upgrade() {
            scope.forget_resource(id);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct ResourceId(pub(crate) u64);

impl ResourceId {
    pub fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

pub(crate) enum ResourceRegistration {
    Subscription(SubscriptionRegistration),
    Listener(ListenerRegistration),
}

impl ResourceRegistration {
    pub(super) fn unregister(self) {
        match self {
            Self::Subscription(subscription) => subscription.unregister(),
            Self::Listener(listener) => {
                listener.unregister();
            }
        }
    }
}

/// Borrowed only while the scope lock protects both admission and registration.
pub(crate) struct ScopeAdmission<'a> {
    pub(super) resources: &'a mut HashMap<ResourceId, ResourceRegistration>,
    pub(super) tracker: &'a TaskTracker,
}

impl ScopeAdmission<'_> {
    pub fn register_resource(&mut self, id: ResourceId, registration: ResourceRegistration) {
        assert!(
            self.resources.insert(id, registration).is_none(),
            "duplicate resource ID"
        );
    }

    pub fn track(&self) -> TaskTrackerToken {
        self.tracker.token()
    }
}
