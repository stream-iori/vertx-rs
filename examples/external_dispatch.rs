//! 从同一外部线程派发回调，并用 EventBus 请求调用 Verticle。
//! cargo run --example external_dispatch
mod support;

use std::sync::{
    Arc,
    mpsc::{Receiver, channel},
};
use std::thread::{ThreadId, current};
use support::batch::Batch;
use vertx_rs::{
    Result, Verticle, Vertx, VertxError, VertxRuntime, diagnostics::ContextId,
    diagnostics::ExecutionInfo, diagnostics::ThreadOperation, eventbus::EventBus,
    eventbus::RequestAddress,
};

type CallbackExecution = (ContextId, ThreadId);

const INSPECT: RequestAddress<(), (ExecutionInfo, ThreadId)> =
    RequestAddress::new("service.inspect");
const CALLBACKS: RequestAddress<(), Vec<CallbackExecution>> =
    RequestAddress::new("service.callbacks");
const BLOCKING_STARTED: RequestAddress<(), Vec<ContextId>> =
    RequestAddress::new("service.blocking_started");
const RUN_BLOCKING: RequestAddress<Receiver<()>, ()> = RequestAddress::new("service.blocking");

struct Service {
    callbacks: Arc<Batch<CallbackExecution>>,
}

impl Verticle for Service {
    async fn start(&mut self, vertx: &vertx_rs::LocalContext) -> Result<()> {
        let started_on = (
            ExecutionInfo::current().expect("managed start"),
            current().id(),
        );
        vertx.request_consumer(&INSPECT)?.handler(move |request| {
            let execution = ExecutionInfo::current().expect("managed request");
            let running_on = (execution, current().id());
            assert_eq!(running_on, started_on);
            support::ignore_late_reply(request.reply(running_on))
        })?;

        let callbacks = self.callbacks.clone();
        vertx
            .request_consumer(&CALLBACKS)?
            .handler(move |request| callbacks.collect(request.into_parts().2))?;

        let blocking_started = Arc::new(Batch::new(1));
        let observation = blocking_started.clone();
        vertx
            .request_consumer(&BLOCKING_STARTED)?
            .handler(move |request| observation.collect(request.into_parts().2))?;

        let instance = vertx.scope();
        vertx
            .request_consumer(&RUN_BLOCKING)?
            .handler(move |request| {
                let instance = instance.clone();
                let blocking_started = blocking_started.clone();
                async move {
                    let (resume, _, reply) = request.into_parts();
                    instance
                        .spawn_blocking(move || {
                            let execution =
                                ExecutionInfo::current().expect("managed blocking work");
                            blocking_started.record(execution.context_id)?;
                            // 外部采样前，保持同步 Worker 工作处于运行状态。
                            resume
                                .recv()
                                .map_err(|_| support::channel_closed("blocking resume"))
                        })?
                        .await??;
                    support::ignore_late_reply(reply.reply(()))
                }
            })?;
        Ok(())
    }
}

fn submit_callbacks(vertx: &Vertx, report: &Arc<Batch<CallbackExecution>>) {
    let scope = vertx.task_scope().unwrap();
    let caller = current().id();
    for _ in 0..2 {
        let report = report.clone();
        scope
            .spawn(async move {
                let context_id = ExecutionInfo::current()
                    .expect("managed callback")
                    .context_id;
                let thread = current().id();
                assert_ne!(thread, caller);
                report
                    .record((context_id, thread))
                    .expect("record callback");
            })
            .unwrap();
    }
}

async fn sample_blocking_work(vertx: &Vertx, bus: &EventBus) -> Result<()> {
    let (resume, wait_for_resume) = channel();
    let request = bus.request(&RUN_BLOCKING, wait_for_resume);
    let observation = async move {
        let observations = bus.request(&BLOCKING_STARTED, ()).await?;
        let [context_id] = observations.as_slice() else {
            unreachable!("one blocking operation was started");
        };
        let snapshot = vertx.diagnostics();
        let worker = snapshot
            .threads
            .iter()
            .find(|thread| {
                thread.context_id == *context_id && thread.operation == ThreadOperation::Blocking
            })
            .ok_or_else(|| VertxError::Other("expected an active blocking operation".into()))?;
        println!(
            "task {} on {:?} currently blocking for {:?}",
            worker.task_id,
            worker.thread_id,
            worker.started_at.elapsed()
        );
        resume
            .send(())
            .map_err(|_| support::channel_closed("blocking resume"))?;
        Ok(())
    };

    // 同时等待业务回复和诊断采样。采样完成后才给 Worker 放行。

    tokio::try_join!(request, observation)?;
    Ok(())
}

async fn run(vertx: &Vertx) -> Result<()> {
    let callbacks = Arc::new(Batch::new(2));
    let group = vertx
        .deploy(Service {
            callbacks: callbacks.clone(),
        })
        .await?;
    let bus = vertx.event_bus();

    // main 使用单线程 Tokio runtime，两次提交都来自这个外部线程。
    assert!(ExecutionInfo::current().is_none());
    submit_callbacks(vertx, &callbacks);
    let observations = bus.request(&CALLBACKS, ()).await?;
    let [
        (first_context, first_thread),
        (second_context, second_thread),
    ] = observations.as_slice()
    else {
        unreachable!("two callbacks were submitted");
    };
    let (request_execution, _) = bus.request(&INSPECT, ()).await?;

    assert_eq!(first_thread, second_thread);
    assert_eq!(first_context, second_context);
    assert_ne!(*first_context, request_execution.context_id);
    assert_ne!(*second_context, request_execution.context_id);
    println!("both tasks in {first_context} ran on {first_thread:?}");
    println!(
        "request ran in deployment context {}",
        request_execution.context_id
    );

    sample_blocking_work(vertx, &bus).await?;

    group.stop().await?;

    let reply_after_stop = bus.request(&INSPECT, ()).await;
    assert!(matches!(
        reply_after_stop,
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
