#![doc = include_str!("../README.md")]

#[cfg(test)]
extern crate self as vertx_rs;

mod blocking_pool;
mod callback;
mod context;
/// Deployment handles and lifetime observation.
pub mod deployment;
mod deployment_group;
pub mod diagnostics;
mod error;
pub mod eventbus;
mod eventloop;
mod execution_info;
pub mod net;
mod scope;
pub mod stream;
/// Managed tasks and cancellation.
pub mod task;
mod thread_group;
mod threading_model;
mod verticle;
mod vertx;
mod worker_pool;

/// Instance construction and shutdown settings.
pub mod runtime {
    pub use crate::blocking_pool::BlockingPoolOptions;
    pub use crate::context::BlockingExecutor;
    pub use crate::eventloop::affinity::CpuAffinity;
    pub use crate::vertx::{ShutdownOptions, VertxBuilder};
}
pub(crate) use callback::CallbackOutput;
pub(crate) use context::ContextId;
pub use context::{ContextHandle, EventLoopContext, StopContext, WorkerContext};
pub(crate) use deployment::{Deployment, DeploymentId};
pub(crate) use deployment_group::DeploymentGroup;
pub(crate) use diagnostics::{DiagnosticsOptions, DiagnosticsSnapshot};
pub use error::{Result, VertxError};
pub(crate) use eventbus::EventBus;
pub(crate) use eventloop::EventLoopId;
pub(crate) use execution_info::{ExecutionInfo, ExecutorThread};
pub(crate) use net::{TcpConnection, TcpListener, TcpServer, TcpServerOptions};
pub(crate) use task::{ManagedTask, TaskId};
pub(crate) use threading_model::ThreadingModel;
pub use verticle::{Verticle, WorkerVerticle};
pub(crate) use vertx::ShutdownOptions;
pub use vertx::Vertx;
#[cfg(test)]
pub(crate) use {diagnostics::CloseStage, eventbus::MessageAddress};
