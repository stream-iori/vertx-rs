//! 请求超时后，已经入队的消息仍可读取，迟到回复得到 ReplyClosed。
//! cargo run --example request_timeout
mod support;

use std::{sync::Arc, time::Duration};
use support::batch::Batch;
use vertx_rs::{
    Result, Verticle, Vertx, VertxError, VertxRuntime,
    eventbus::RequestAddress,
    eventbus::{ConsumerOptions, RequestOptions},
};

const LOOKUP: RequestAddress<Lookup, u32> = RequestAddress::new("lookup");
const FIRST_STARTED: RequestAddress<(), Vec<()>> = RequestAddress::new("lookup.first_started");
const WAIT_FOR_RELEASE: RequestAddress<(), Vec<()>> = RequestAddress::new("lookup.wait");
const RELEASE: RequestAddress<(), ()> = RequestAddress::new("lookup.release");
const LATE_REPLY: RequestAddress<(), Vec<Result<()>>> = RequestAddress::new("lookup.late_reply");

enum Lookup {
    HoldFirst,
    ReportLateReply,
}

struct LookupService;

impl Verticle for LookupService {
    async fn start(&mut self, vertx: &vertx_rs::LocalContext) -> Result<()> {
        let bus = vertx.event_bus();

        let gate = Arc::new(Batch::new(1));
        let waiting = gate.clone();
        vertx
            .request_consumer(&WAIT_FOR_RELEASE)?
            .handler(move |request| waiting.collect(request.into_parts().2))?;
        vertx.request_consumer(&RELEASE)?.handler(move |request| {
            gate.record(())?;
            support::ignore_late_reply(request.reply(()))
        })?;

        let first_started = Arc::new(Batch::new(1));
        let first_observation = first_started.clone();
        vertx
            .request_consumer(&FIRST_STARTED)?
            .handler(move |request| first_observation.collect(request.into_parts().2))?;

        let late_reply = Arc::new(Batch::new(1));
        let late_observation = late_reply.clone();
        vertx
            .request_consumer(&LATE_REPLY)?
            .handler(move |request| late_observation.collect(request.into_parts().2))?;

        vertx
            .request_consumer_with(&LOOKUP, ConsumerOptions::new().with_max_in_flight(1))?
            .handler(move |request| {
                let bus = bus.clone();
                let first_started = first_started.clone();
                let late_reply = late_reply.clone();
                async move {
                    let (lookup, _, reply) = request.into_parts();
                    match lookup {
                        Lookup::HoldFirst => {
                            first_started.record(())?;
                            bus.request(&WAIT_FOR_RELEASE, ()).await?;
                            reply.reply(0)
                        }
                        Lookup::ReportLateReply => late_reply.record(reply.reply(42)),
                    }
                }
            })?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    vertx.deploy(LookupService).await?;
    let bus = vertx.event_bus();

    let first_request = bus.request(&LOOKUP, Lookup::HoldFirst);
    let check_timeout_and_release = async {
        bus.request(&FIRST_STARTED, ()).await?;

        // 第一条占住串行处理名额，第二条已入队但调用方先超时。
        let timeout = Duration::from_millis(30);
        let options = RequestOptions::new().with_timeout(timeout);
        let result = bus
            .request_with(&LOOKUP, Lookup::ReportLateReply, options)
            .await;
        assert!(matches!(result, Err(VertxError::Timeout(limit)) if limit == timeout));
        println!("caller: the queued request timed out");

        bus.request(&RELEASE, ()).await
    };
    let (first_response, ()) = tokio::try_join!(first_request, check_timeout_and_release)?;
    assert_eq!(first_response, 0);
    assert!(matches!(
        bus.request(&LATE_REPLY, ()).await?.as_slice(),
        [Err(VertxError::ReplyClosed)]
    ));
    println!("consumer: processed the queued request; reply returned ReplyClosed");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _log_guard = support::init_tracing();
    let mut runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    support::run_and_close(&mut runtime, run).await
}
