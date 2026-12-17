//! 复用实例级 Context，观察它提交的 blocking 工作，再向另一个部署发请求。
//! cargo run --example external_dispatch

mod support;

use std::{
    sync::mpsc,
    thread::{self, ThreadId},
};
use tokio::sync::oneshot;
use vertx_rs::{
    ContextHandle, EventLoopContext, Result, Vertx, VertxError,
    diagnostics::{ContextId, ExecutionInfo, ThreadOperation},
    eventbus::RequestAddress,
};

type Location = (ContextId, ThreadId);
const INSPECT: RequestAddress<(), Location> = RequestAddress::new("service.inspect");

fn location() -> Location {
    let info = ExecutionInfo::current().expect("在受管代码内");
    (info.context_id, thread::current().id())
}

async fn start(ctx: &EventLoopContext) -> Result<()> {
    let event_bus = ctx.vertx().event_bus();
    let home = location();
    event_bus.respond(&INSPECT, move |_| async move {
        let here = location();
        assert_eq!(here, home);
        here
    })?;

    Ok(())
}

async fn sample_worker(vertx: &Vertx, context: &ContextHandle) -> Result<()> {
    let (started, ready) = oneshot::channel();
    let (release, resume) = mpsc::channel();

    // 让 Worker 在采样期间保持运行，应用提前退出也会解除等待。
    let job = context.spawn_blocking(move || {
        let _ = started.send(());
        resume.recv()
    })?;
    ready
        .await
        .map_err(|_| support::channel_closed("started"))?;

    let snapshot = vertx.diagnostics_snapshot();
    let worker = snapshot
        .active_thread_operations
        .iter()
        .find(|thread| {
            thread.context_id == context.id() && thread.operation == ThreadOperation::Blocking
        })
        .expect("Worker 正在等待放行");
    println!(
        "{} 在 {:?} 上已运行 {:?}",
        worker.task_id,
        worker.thread_id,
        worker.started_at.elapsed()
    );

    release
        .send(())
        .map_err(|_| support::channel_closed("resume"))?;
    job.await?.map_err(|_| support::channel_closed("resume"))
}

async fn run(vertx: &Vertx) -> Result<()> {
    let deployment = vertx.deployer().start(start).await?;
    let event_bus = vertx.event_bus();

    // main 的 Tokio 线程没有绑定 Context。复用同一个句柄，让两个任务在同一 Context 上执行。
    assert!(ExecutionInfo::current().is_none());
    let context_handle = vertx.new_context()?;
    let first = context_handle.spawn(async { location() })?.await?;
    let second = context_handle.spawn(async { location() })?.await?;
    assert_eq!(first, second);
    assert_ne!(first.1, thread::current().id());
    sample_worker(vertx, &context_handle).await?;

    let (service, _) = event_bus.request(&INSPECT, ()).await?;
    assert_ne!(first.0, service);
    println!("两次回调都在 {first:?}，请求由部署 {service} 处理");

    deployment.stop().await?;
    assert!(matches!(
        event_bus.request(&INSPECT, ()).await,
        Err(VertxError::NoConsumer(address)) if address == INSPECT.address()
    ));
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(2)
        .worker_threads(2)
        .build()?;
    support::run_and_close(&vertx, run).await
}
