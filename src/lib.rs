#![doc = include_str!("../README.md")]

#[cfg(test)]
extern crate self as vertx_rs;

mod callback;
mod context;
mod deployment;
mod deployment_group;
mod diagnostics;
mod error;
/// Typed, bounded, in-process routing and scoped receivers.
pub mod eventbus;
mod eventloop;
mod execution_info;
mod scope;
mod streams;
mod task;
mod tcp;
mod threading_model;
mod verticle;
mod vertx;
mod worker_pool;

pub use callback::CallbackOutput;
pub use context::ContextId;
pub use deployment::{Deployment, DeploymentId};
pub use deployment_group::DeploymentGroup;
pub use diagnostics::{
    CloseStage, DeploymentSnapshot, DeploymentStage, DiagnosticsOptions, DiagnosticsSnapshot,
    QueueSnapshot, TaskSnapshot, TaskStage, ThreadOperation, ThreadSnapshot,
};
pub use error::{Result, VertxError};
pub use eventbus::{EventBus, MessageAddress, RequestAddress};
pub use eventloop::EventLoopId;
pub use execution_info::{ExecutionInfo, ExecutorThread};
pub use streams::{PipeOptions, pipe_to, pipe_to_with};
pub use task::{TaskHandle, TaskId};
pub use tcp::{TcpConnection, TcpIncoming, TcpServer, TcpServerOptions};
pub use threading_model::ThreadingModel;
pub use verticle::{Verticle, WorkerVerticle};
pub use vertx::{ShutdownOptions, Vertx, VertxRuntime, VertxRuntimeBuilder};
