use super::{BlockingPool, BlockingPoolOptions};
use crate::error::retain_failure;
use crate::{Result, VertxError};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::thread::ThreadId;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct PoolId(usize);

impl PoolId {
    pub const DEFAULT: Self = Self(0);
}

#[derive(Default)]
pub(crate) struct PoolConfig {
    pub default: BlockingPoolOptions,
    pub named: Vec<(Arc<str>, BlockingPoolOptions)>,
}

impl PoolConfig {
    pub fn validate(&self, workers: usize) -> Result<()> {
        let mut names = HashSet::from(["default"]);
        let mut total = workers;
        for (name, options) in std::iter::once(("default", self.default)).chain(
            self.named
                .iter()
                .map(|(name, options)| (name.as_ref(), *options)),
        ) {
            if options.threads == 0 || options.max_tasks < options.threads {
                return Err(VertxError::InvalidOptions(format!(
                    "blocking pool {name} requires max_tasks >= threads > 0"
                )));
            }
            total = total.checked_add(options.threads).ok_or_else(|| {
                VertxError::InvalidOptions("Worker and blocking thread counts overflow".into())
            })?;
        }
        for (name, _) in &self.named {
            if name.trim().is_empty() || name.contains('\0') || !names.insert(name.as_ref()) {
                return Err(VertxError::InvalidOptions(format!(
                    "invalid or duplicate blocking pool name {name:?}"
                )));
            }
        }
        Ok(())
    }
}

// Immutable after startup. An executor only needs a ContextHandle and an index.
pub(crate) struct BlockingPools {
    pools: Vec<BlockingPool>,
    names: HashMap<Arc<str>, PoolId>,
}

impl BlockingPools {
    pub fn start(config: PoolConfig, instance: u64, workers: usize) -> Result<Self> {
        let mut registry = Self {
            pools: Vec::new(),
            names: HashMap::new(),
        };
        let mut first_slot = workers;
        let default = (Arc::from("default"), config.default);
        for (name, options) in std::iter::once(default).chain(config.named) {
            let id = PoolId(registry.pools.len());
            let pool = BlockingPool::start(instance, id, name.clone(), options, first_slot)
                .map_err(|error| {
                    registry.begin_stop();
                    let mut result = Err(error);
                    for error in registry.join_threads() {
                        retain_failure(&mut result, error);
                    }
                    result.expect_err("pool startup failure retains its cause")
                })?;
            registry.names.insert(name, id);
            registry.pools.push(pool);
            first_slot += options.threads;
        }
        Ok(registry)
    }

    pub fn lookup(&self, name: &str) -> Result<PoolId> {
        self.names
            .get(name)
            .copied()
            .ok_or_else(|| VertxError::BlockingPoolNotFound { name: name.into() })
    }

    pub fn get(&self, id: PoolId) -> &BlockingPool {
        &self.pools[id.0]
    }

    pub fn thread_ids(&mut self) -> impl Iterator<Item = ThreadId> + '_ {
        self.pools
            .iter_mut()
            .flat_map(|pool| pool.group.thread_ids())
    }

    pub fn begin_stop(&self) {
        for pool in &self.pools {
            pool.queue.close();
        }
    }

    pub fn join_threads(&self) -> Vec<VertxError> {
        self.pools
            .iter()
            .rev()
            .flat_map(BlockingPool::join)
            .collect()
    }

    pub async fn wait_for_exit(&self) {
        for pool in &self.pools {
            pool.group.wait_for_exit().await;
        }
    }
}
