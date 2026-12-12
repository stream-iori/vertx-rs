//! CPU placement is decided once, before any EventLoop accepts work.

use super::EventLoopId;
use crate::diagnostics::{AffinityStatus, EventLoopAffinity, lifecycle_log};
use std::io;
use std::thread::ThreadId;

/// CPU placement for EventLoop threads. Worker and blocking threads are unaffected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CpuAffinity {
    /// Leave scheduling to the OS. The default pool size is twice the available
    /// parallelism. This is the default outside Linux.
    #[cfg_attr(not(target_os = "linux"), default)]
    Disabled,
    /// On Linux, distribute threads over the caller's allowed logical CPUs.
    /// Binding is best effort. Other platforms ignore this setting.
    #[cfg_attr(target_os = "linux", default)]
    Auto,
}

pub(crate) enum AffinityPlan {
    Disabled,
    Unsupported,
    // An empty set means discovery failed. Keep the Auto thread count.
    Auto(Vec<usize>),
}

impl AffinityPlan {
    pub(crate) fn discover(policy: CpuAffinity, instance: u64) -> Self {
        match policy {
            CpuAffinity::Disabled => Self::Disabled,
            CpuAffinity::Auto if !cfg!(target_os = "linux") => Self::Unsupported,
            CpuAffinity::Auto => Self::auto(instance, platform::allowed_cpus()),
        }
    }

    fn auto(instance: u64, allowed: io::Result<Vec<usize>>) -> Self {
        let error = match allowed {
            Ok(cpus) if !cpus.is_empty() => return Self::Auto(cpus),
            Ok(_) => io::Error::other("empty CPU affinity mask"),
            Err(error) => error,
        };
        lifecycle_log(|| {
            tracing::warn!(instance_id = instance, error = %error,
                "cannot determine allowed CPUs, leaving EventLoops unbound");
        });
        Self::Auto(Vec::new())
    }

    pub(crate) fn default_size(&self, parallelism: usize) -> usize {
        match self {
            Self::Auto(cpus) if !cpus.is_empty() => parallelism.min(cpus.len()),
            Self::Auto(_) => parallelism,
            Self::Disabled | Self::Unsupported => parallelism.saturating_mul(2),
        }
    }

    pub(super) fn target(&self, index: usize) -> Option<usize> {
        match self {
            Self::Auto(cpus) if !cpus.is_empty() => Some(cpus[index % cpus.len()]),
            _ => None,
        }
    }

    // Report on the builder thread so the caller's tracing subscriber sees failures.
    pub(super) fn outcome(
        &self,
        instance: u64,
        event_loop_id: EventLoopId,
        thread_id: ThreadId,
        error: Option<io::Error>,
    ) -> EventLoopAffinity {
        let requested_cpu = self.target(event_loop_id.0);
        let status = match self {
            Self::Disabled => AffinityStatus::Disabled,
            Self::Unsupported => AffinityStatus::Unsupported,
            Self::Auto(_) if requested_cpu.is_some() && error.is_none() => AffinityStatus::Bound,
            Self::Auto(_) => AffinityStatus::Fallback,
        };
        if let Some(error) = error {
            lifecycle_log(|| {
                tracing::warn!(instance_id = instance, %event_loop_id, requested_cpu,
                    %error, "cannot bind EventLoop, keeping inherited CPU affinity");
            });
        }
        EventLoopAffinity {
            event_loop_id,
            thread_id,
            requested_cpu,
            bound_cpu: requested_cpu.filter(|_| status == AffinityStatus::Bound),
            status,
        }
    }
}

#[cfg(target_os = "linux")]
pub(super) mod platform {
    use rustix::thread::{CpuSet, sched_getaffinity, sched_setaffinity};
    use std::io;

    pub(super) fn allowed_cpus() -> io::Result<Vec<usize>> {
        let mask = sched_getaffinity(None)?;
        Ok((0..CpuSet::MAX_CPU)
            .filter(|&cpu| mask.is_set(cpu))
            .collect())
    }

    pub(in crate::eventloop) fn bind(cpu: usize) -> io::Result<()> {
        // Only indices obtained from the same CpuSet representation reach here.
        let mut mask = CpuSet::new();
        mask.set(cpu);
        sched_setaffinity(None, &mask)?;
        Ok(())
    }
}

#[cfg(not(target_os = "linux"))]
pub(super) mod platform {
    use std::io;

    pub(super) fn allowed_cpus() -> io::Result<Vec<usize>> {
        Err(io::ErrorKind::Unsupported.into())
    }

    pub(in crate::eventloop) fn bind(_: usize) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }
}
