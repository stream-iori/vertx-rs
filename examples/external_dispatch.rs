//! 从同一外部线程派发回调，并用 EventBus 请求调用 Verticle。
//! cargo run --example external_dispatch
mod support;

use std::sync::mpsc::{Receiver, channel};
use std::thread::{ThreadId, current};
use tokio::sync::{mpsc, oneshot};
use vertx_rs::{
    ContextId, EventBus, ExecutionInfo, RequestAddress, Result, ThreadOperation, Verticle, Vertx,
    VertxError,
};

const INSPECT: RequestAddress<(), (ExecutionInfo, ThreadId)> =
    RequestAddress::new("service.inspect");
const RUN_BLOCKING: RequestAddress<BlockingProbe, ()> = RequestAddress::new("service.blocking");

struct BlockingProbe {
    notify_start: oneshot::Sender<ContextId>,
    resume: Receiver<()>,
}

impl BlockingProbe {
    fn run(self) -> Result<()> {
        let execution = ExecutionInfo::current().expect("managed blocking work");
        self.notify_start
            .send(execution.context_id)
            .map_err(|_| support::channel_closed("blocking startup"))?;
        self.resume
            .recv()
            .map_err(|_| support::channel_closed("blocking resume"))
    }
}

struct Service {
    started: Option<oneshot::Sender<(ExecutionInfo, ThreadId)>>,
}

impl Verticle for Service {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let bus = vertx.event_bus();
        let inspect = bus.request_consumer(&INSPECT)?;
        inspect.handler(|request| {
            let execution = ExecutionInfo::current().expect("managed request");
            support::ignore_late_reply(request.reply((execution, current().id())))
        })?;

        let instance = vertx.clone();
        let blocking = bus.request_consumer(&RUN_BLOCKING)?;
        blocking.processor(
            move |request: vertx_rs::RequestMessage<BlockingProbe, ()>| {
                let instance = instance.clone();
                async move {
                    let (probe, _, reply) = request.into_parts();
                    // let work = instance.execute_blocking(move || probe.run());
                    // let work_result = work.await;
                    // work_result?;
                    instance.execute_blocking(move || probe.run()).await?;
                    support::ignore_late_reply(reply.reply(()))
                }
            },
        )?;

        let execution = ExecutionInfo::current().expect("managed start");
        self.started
            .take()
            .expect("start called once")
            .send((execution, current().id()))
            .map_err(|_| support::channel_closed("service startup"))
    }
}

fn submit_callbacks(vertx: &Vertx, report: mpsc::UnboundedSender<(ContextId, ThreadId)>) {
    let caller = current().id();
    // 两次短回调用来观察派发位置。业务请求走下面的 EventBus。
    for _ in 0..2 {
        let report = report.clone();
        vertx.run_on_context(move |vertx| {
            assert!(vertx.current_deployment().is_none());
            let context_id = ExecutionInfo::current()
                .expect("managed callback")
                .context_id;
            let thread = current().id();
            assert_ne!(thread, caller);
            report.send((context_id, thread)).ok();
        });
    }
}

async fn sample_blocking_work(vertx: &Vertx, bus: &EventBus) -> Result<()> {
    let (notify_start, started) = oneshot::channel();
    let (resume, wait_for_resume) = channel();
    let probe = BlockingProbe {
        notify_start,
        resume: wait_for_resume,
    };
    let request = bus.request(&RUN_BLOCKING, probe);
    let observation = async move {
        // let start_result = started.await;
        // let context_id = start_result.map_err(|_| support::channel_closed("blocking startup"))?;
        let context_id = started
            .await
            .map_err(|_| support::channel_closed("blocking startup"))?;
        let snapshot = vertx.diagnostics();
        let worker = snapshot
            .threads
            .iter()
            .find(|thread| {
                thread.context_id == context_id && thread.operation == ThreadOperation::Blocking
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
    // let result = tokio::try_join!(request, observation);
    // result?;
    tokio::try_join!(request, observation)?;
    Ok(())
}

async fn run(vertx: &Vertx) -> Result<()> {
    let (notify_start, started) = oneshot::channel();
    let service = Service {
        started: Some(notify_start),
    };
    // let startup = vertx.deploy(service);
    // let startup_result = startup.await;
    // let group = startup_result?;
    let group = vertx.deploy(service).await?;
    let bus = vertx.event_bus();

    // let start_result = started.await;
    // let (execution, owner_thread) =
    //     start_result.map_err(|_| support::channel_closed("service startup"))?;
    let (execution, owner_thread) = started
        .await
        .map_err(|_| support::channel_closed("service startup"))?;

    // main 使用单线程 Tokio runtime，两次提交都来自这个外部线程。
    assert!(ExecutionInfo::current().is_none());
    let (report, mut callbacks) = mpsc::unbounded_channel();
    submit_callbacks(vertx, report);

    // let receive_first = callbacks.recv();
    // let first_observation = receive_first.await;
    // let (first_context, first_thread) =
    //     first_observation.ok_or_else(|| support::channel_closed("first callback observation"))?;
    let (first_context, first_thread) = callbacks
        .recv()
        .await
        .ok_or_else(|| support::channel_closed("first callback observation"))?;

    // let receive_second = callbacks.recv();
    // let second_observation = receive_second.await;
    // let (second_context, second_thread) =
    //     second_observation.ok_or_else(|| support::channel_closed("second callback observation"))?;
    let (second_context, second_thread) = callbacks
        .recv()
        .await
        .ok_or_else(|| support::channel_closed("second callback observation"))?;

    // let request = bus.request(&INSPECT, ());
    // let reply_result = request.await;
    // let (request_execution, request_thread) = reply_result?;
    let (request_execution, request_thread) = bus.request(&INSPECT, ()).await?;
    assert_eq!(request_execution, execution);
    assert_eq!(request_thread, owner_thread);

    assert_eq!(first_thread, second_thread);
    assert_ne!(first_context, second_context);
    assert_ne!(first_context, request_execution.context_id);
    assert_ne!(second_context, request_execution.context_id);
    println!("instance contexts {first_context} and {second_context} ran on {first_thread:?}");
    println!(
        "request ran in deployment context {}",
        request_execution.context_id
    );

    // let demonstration = sample_blocking_work(vertx, &bus);
    // let demonstration_result = demonstration.await;
    // demonstration_result?;
    sample_blocking_work(vertx, &bus).await?;

    // let stopping = group.stop();
    // let stop_result = stopping.await;
    // stop_result?;
    group.stop().await?;
    // let request = bus.request(&INSPECT, ());
    // let reply_after_stop = request.await;
    let reply_after_stop = bus.request(&INSPECT, ()).await;
    assert!(matches!(
        reply_after_stop,
        Err(VertxError::NoConsumer(address)) if address == INSPECT.address()
    ));
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(2)
        .worker_threads(2)
        .build()?;
    // let scenario = run(&vertx);
    // let run_and_close = support::run_and_close(&vertx, scenario);
    // run_and_close.await
    support::run_and_close(&vertx, run(&vertx)).await
}
