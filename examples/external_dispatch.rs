//! 在应用线程复用 ContextHandle，向另一个部署发请求，并观察它提交的 blocking 工作。
//! cargo run --example external_dispatch

mod support;

use std::{
    sync::mpsc,
    thread::{self, ThreadId},
};
use tokio::sync::oneshot;
use vertx_rs::{
    EventLoopContext, Result, Vertx, VertxError, VertxRuntime,
    diagnostics::{ContextId, ExecutionInfo, ThreadOperation},
    eventbus::RequestAddress,
};

type Location = (ContextId, ThreadId);
const INSPECT: RequestAddress<(), Location> = RequestAddress::new("service.inspect");
const RUN_BLOCKING: RequestAddress<Work, ()> = RequestAddress::new("service.blocking");

fn location() -> Location {
    let info = ExecutionInfo::current().expect("在受管代码内");
    (info.context_id, thread::current().id())
}

struct Work {
    started: oneshot::Sender<ContextId>,
    resume: mpsc::Receiver<()>,
}

impl Work {
    fn run(self) -> Result<()> {
        self.started
            .send(location().0)
            .map_err(|_| support::channel_closed("started"))?;
        // 仅占用 Worker。应用采样完成后放行，放弃采样时丢弃发送端也能解除等待。
        self.resume
            .recv()
            .map_err(|_| support::channel_closed("resume"))
    }
}

async fn start(ctx: &EventLoopContext) -> Result<()> {
    let event_bus = ctx.vertx().event_bus();
    let home = location();
    event_bus.respond(&INSPECT, move |_| async move {
        let here = location();
        assert_eq!(here, home);
        here
    })?;

    let context_handle = ctx.handle();
    event_bus.on_request(&RUN_BLOCKING, move |request| {
        let context_handle = context_handle.clone();
        async move {
            let (work, _, reply_sender) = request.into_parts();
            context_handle.spawn_blocking(move || work.run())?.await??;
            support::ignore_late_reply(reply_sender.send(()))
        }
    })?;
    Ok(())
}

async fn sample_worker(vertx: &Vertx, service: ContextId) -> Result<()> {
    let (started, ready) = oneshot::channel();
    let (release, resume) = mpsc::channel();
    let event_bus = vertx.event_bus();
    let request = event_bus.request(&RUN_BLOCKING, Work { started, resume });
    let inspect = async move {
        let id = ready
            .await
            .map_err(|_| support::channel_closed("started"))?;
        assert_eq!(id, service);
        let snapshot = vertx.diagnostics_snapshot();
        let worker = snapshot
            .active_thread_operations
            .iter()
            .find(|thread| thread.context_id == id && thread.operation == ThreadOperation::Blocking)
            .expect("Worker 正在等待放行");
        println!(
            "{} 在 {:?} 上已运行 {:?}",
            worker.task_id,
            worker.thread_id,
            worker.started_at.elapsed()
        );
        release
            .send(())
            .map_err(|_| support::channel_closed("resume"))
    };
    tokio::try_join!(request, inspect)?;
    Ok(())
}

async fn run(vertx: &Vertx) -> Result<()> {
    let deployment = vertx.deploy_with_start(start).await?;
    let event_bus = vertx.event_bus();

    // main 的 Tokio 线程没有绑定 Context。复用同一个句柄，让两个任务在同一 Context 上执行。
    assert!(ExecutionInfo::current().is_none());
    let context_handle = vertx.new_context()?;
    let first = context_handle.spawn(async { location() })?;
    let second = context_handle.spawn(async { location() })?;
    let (a, b) = tokio::try_join!(first, second)?;
    assert_eq!(a, b);
    assert_ne!(a.1, thread::current().id());

    let (service, _) = event_bus.request(&INSPECT, ()).await?;
    assert_ne!(a.0, service);
    println!("两次回调都在 {a:?}，请求由部署 {service} 处理");
    sample_worker(vertx, service).await?;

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
    let mut runtime = VertxRuntime::builder()
        .event_loop_threads(2)
        .worker_threads(2)
        .build()?;
    support::run_and_close(&mut runtime, run).await
}
