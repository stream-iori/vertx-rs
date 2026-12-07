//! vertx-rs 0.3: thread-affine deployments with asynchronous start/stop.
//!
//! See `docs/index.md` in the repository for the design rationale.

#[cfg(test)]
extern crate self as vertx_rs;

mod callback;
mod context;
mod deployment;
mod deployment_group;
mod diagnostics;
mod error;
mod eventbus;
mod eventloop;
mod execution_info;
mod scope;
mod streams;
mod task;
mod tcp;
mod threading_model;
mod timer;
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
pub use eventbus::{
    BytesCodec, Codec, Consumer, ConsumerOptions, DefaultCodec, DeliveryOptions, Envelope,
    EventBus, Headers, Identity, LocalTransform, MessageAddress, Processor, PublishReport,
    RequestAdapter, RequestAdapterBuilder, RequestAddress, RequestMessage, RequestOptions,
    ResponseMessage, Subscription, TypedReplyHandle, U32BeCodec, Utf8Codec,
};
pub use eventloop::EventLoopId;
pub use execution_info::{ExecutionInfo, ExecutorThread};
pub use streams::{PipeOptions, pipe_to, pipe_to_with};
pub use task::{TaskHandle, TaskId};
pub use tcp::{TcpConnection, TcpIncoming, TcpServer, TcpServerOptions};
pub use threading_model::ThreadingModel;
pub use timer::{Periodic, Timer, TimerHandle};
pub use verticle::{Verticle, WorkerVerticle};
pub use vertx::{ShutdownOptions, Vertx, VertxBuilder};
