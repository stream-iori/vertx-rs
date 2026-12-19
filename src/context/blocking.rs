use super::{Context, ContextHandle};
use crate::Result;
use crate::blocking_pool::PoolId;
use crate::task::TaskHandle;

/// A reusable binding between one Context and one fixed blocking pool.
/// Clones share the binding. A deployment binding does not keep the deployment alive.
/// Dropping the handle leaves accepted work running. Stop the deployment or
/// await [`crate::Vertx::close`] to wait for its work and release resources.
#[derive(Clone)]
pub struct BlockingExecutor {
    context: ContextHandle,
    pool: PoolId,
    cleanup: bool,
}

impl BlockingExecutor {
    /// Submits immediately. A full pool returns [`crate::VertxError::Overloaded`].
    /// A stopped deployment or closed instance rejects new jobs. A binding from
    /// [`crate::StopContext`] is usable only inside that stop callback.
    /// Aborting a queued job skips its closure. Running work cannot be interrupted.
    pub fn spawn<F, T>(&self, work: F) -> Result<TaskHandle<T>>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let mut ctx = self.context.resolve()?;
        ctx.cleanup = self.cleanup;
        ctx.submit_blocking(work, self.pool)
    }
}

impl Context {
    fn check_cleanup(&self) -> Result<()> {
        if self.cleanup && !Self::with_current(|c| c.is_some_and(|c| c.cleanup && c.same(self))) {
            return Err(self.scope().terminated());
        }
        Ok(())
    }

    pub(crate) fn blocking_executor(&self, name: &str) -> Result<BlockingExecutor> {
        if self.cleanup {
            self.check_cleanup()?;
        } else {
            self.ensure_accepting_work()?;
        }
        let pool = self.data.executors.blocking.lookup(name)?;
        Ok(BlockingExecutor {
            context: ContextHandle::new(self.clone()),
            pool,
            cleanup: self.cleanup,
        })
    }

    pub(crate) fn submit_blocking<F, T>(&self, work: F, pool: PoolId) -> Result<TaskHandle<T>>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.check_cleanup()?;
        // A cleanup closure cannot pass the stop callback's privileges on.
        let mut ctx = self.clone();
        ctx.cleanup = false;
        self.data
            .executors
            .blocking
            .get(pool)
            .submit(ctx, self.cleanup, work)
    }
}

macro_rules! blocking_methods {
    ($ty:ty, $get:expr) => {
        impl $ty {
            /// Submits to the default blocking pool. A full pool returns
            /// [`crate::VertxError::Overloaded`]. Cancellation skips queued work only.
            /// During stop, the same capacity applies and cleanup is tracked until completion.
            pub fn spawn_blocking<F, T>(&self, f: F) -> Result<TaskHandle<T>>
            where
                F: FnOnce() -> T + Send + 'static,
                T: Send + 'static,
            {
                ($get)(self)?.submit_blocking(f, PoolId::DEFAULT)
            }

            /// Binds an existing pool to this Context. Repeated bindings share
            /// the same submission order when the pool is ordered.
            /// Unknown names return
            /// [`crate::VertxError::BlockingPoolNotFound`]. A stop callback may only
            /// use its binding during that callback.
            pub fn blocking_executor(&self, name: &str) -> Result<BlockingExecutor> {
                ($get)(self)?.blocking_executor(name)
            }
        }
    };
}
blocking_methods!(
    crate::EventLoopContext,
    |c: &crate::EventLoopContext| -> Result<Context> {
        c.ctx.check_current()?;
        Ok(c.ctx.clone())
    }
);
blocking_methods!(
    crate::WorkerContext,
    |c: &crate::WorkerContext| -> Result<Context> {
        c.ctx.check_current()?;
        Ok(c.ctx.clone())
    }
);
blocking_methods!(
    crate::StopContext,
    |c: &crate::StopContext| -> Result<Context> { Ok(c.0.clone()) }
);
blocking_methods!(ContextHandle, ContextHandle::resolve);
