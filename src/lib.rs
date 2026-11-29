//! vertx-rs 0.3: thread-affine deployments with asynchronous start/stop.
//!
//! See `docs/index.md` in the repository for the design rationale.

mod context;
mod deployment;
mod deployment_group;
mod deployment_options;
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

pub use context::ContextId;
pub use deployment::{Deployment, DeploymentId};
pub use deployment_group::DeploymentGroup;
pub use deployment_options::DeploymentOptions;
pub use diagnostics::{
    CloseStage, DeploymentSnapshot, DeploymentStage, DiagnosticsOptions, DiagnosticsSnapshot,
    QueueSnapshot, TaskSnapshot, TaskStage, ThreadOperation, ThreadSnapshot,
};
pub use error::{Result, VertxError};
pub use eventbus::{
    Consumer, ConsumerOptions, DeliveryOptions, Envelope, EventBus, Headers, IncomingRequest,
    MessageAddress, MessageProcessing, MessageSink, MessageTarget, PublishReport, ReplyHandle,
    RequestAddress, RequestConsumer, RequestOptions, RequestTarget, Response, TypedReplyHandle,
};
pub use eventloop::EventLoopId;
pub use execution_info::{ExecutionInfo, ExecutorThread};
pub use streams::{PipeOptions, pipe_to, pipe_to_with};
pub use task::{TaskAbortHandle, TaskHandle, TaskId};
pub use tcp::{TcpConnection, TcpIncoming, TcpServer, TcpServerOptions};
pub use threading_model::ThreadingModel;
pub use timer::{Periodic, Timer};
pub use verticle::{Verticle, WorkerVerticle};
pub use vertx::{DispatchTarget, ShutdownOptions, Vertx, VertxBuilder};
