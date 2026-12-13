//! Instance-wide admission is shared by the root and all deployments.
//! Draining rejects new ingress but allows work for existing connections.
use crate::{Result, VertxError};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Default)]
pub(crate) struct InstanceAdmission(Arc<AtomicU8>);

#[repr(u8)]
enum InstancePhase {
    Open = 0,
    Draining,
    Closed,
}

impl InstanceAdmission {
    pub(crate) fn close(&self) -> bool {
        self.0.swap(InstancePhase::Closed as u8, Ordering::AcqRel) != InstancePhase::Closed as u8
    }

    pub fn begin_draining(&self) {
        self.0
            .compare_exchange(
                InstancePhase::Open as u8,
                InstancePhase::Draining as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .expect("draining starts only after claiming instance shutdown");
    }

    pub fn ensure_open_for_ingress(&self) -> Result<()> {
        match self.0.load(Ordering::Acquire) {
            phase if phase == InstancePhase::Open as u8 => Ok(()),
            phase if phase == InstancePhase::Draining as u8 => Err(VertxError::VertxDraining),
            _ => Err(VertxError::VertxClosed),
        }
    }

    #[inline]
    pub fn is_closed(&self) -> bool {
        self.0.load(Ordering::Acquire) == InstancePhase::Closed as u8
    }
}
