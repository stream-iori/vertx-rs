//! Supplemental scenarios. No percentage gate here: see the messaging bench.
mod support;
use futures::{StreamExt, stream};
use std::num::NonZeroU32;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};
use vertx_rs::{
    EventLoopContext, Result, Verticle, Vertx, WorkerVerticle,
    eventbus::EventBus,
    eventbus::MessageAddress,
    eventbus::RequestAddress,
    eventbus::{DeliveryOptions, MessageObservationMode},
};

const N: usize = 150_000;
const INPUT: MessageAddress<usize> = MessageAddress::new("input");
const OTHER: MessageAddress<usize> = MessageAddress::new("other");
const BYTES: MessageAddress<[u8; 1024]> = MessageAddress::new("bytes");

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Case {
    Mpsc,
    Stable,
    Bound,
    SerialAsync,
    Worker,
    FourProducers,
    TwoConsumers,
    Alternating,
    Headers,
    MultiHeaders,
    AlternatingBound,
    Cold,
    Payload1024,
    Sampled,
    Full,
    SlowReader,
}

impl Case {
    fn mode(self) -> MessageObservationMode {
        match self {
            Self::Sampled => MessageObservationMode::Sampled {
                every: NonZeroU32::new(1024).unwrap(),
            },
            Self::Full | Self::SlowReader => MessageObservationMode::Full,
            _ => MessageObservationMode::Off,
        }
    }
}

struct Worker(Option<oneshot::Sender<()>>);

impl WorkerVerticle for Worker {
    async fn start(&mut self, ctx: &vertx_rs::WorkerContext) -> Result<()> {
        let mut finish = self.0.take();
        let mut next = 0;
        ctx.vertx()
            .event_bus()
            .consumer(&INPUT)?
            .register(move |message| {
                assert_eq!(next, message.into_body());
                next += 1;
                if next == N {
                    finish.take().unwrap().send(()).unwrap();
                }
                Ok(())
            })?;
        Ok(())
    }
}

async fn produce(event_bus: &EventBus, case: Case, tx: mpsc::Sender<usize>) {
    match case {
        Case::Mpsc => {
            for i in 0..N {
                tx.send(i).await.unwrap();
            }
        }
        Case::Bound => {
            let sender = event_bus.sender(&INPUT);
            for i in 0..N {
                sender.send(i).await.unwrap();
            }
        }
        Case::Cold => {
            let names: Vec<_> = (0..100).map(|i| format!("route-{i}")).collect();
            for i in 0..N {
                event_bus
                    .send(&MessageAddress::new(&names[i % 100]), i)
                    .await
                    .unwrap();
            }
        }
        Case::AlternatingBound => {
            let senders = [event_bus.sender(&INPUT), event_bus.sender(&OTHER)];
            for i in 0..N {
                senders[i % 2].send(i).await.unwrap();
            }
        }
        Case::Alternating => {
            for i in 0..N {
                event_bus
                    .send(if i % 2 == 0 { &INPUT } else { &OTHER }, i)
                    .await
                    .unwrap();
            }
        }
        Case::FourProducers => {
            let mut jobs = tokio::task::JoinSet::new();
            for id in 0..4 {
                let event_bus = event_bus.clone();
                jobs.spawn(async move {
                    for i in (id..N).step_by(4) {
                        event_bus.send(&INPUT, i).await.unwrap();
                    }
                });
            }
            jobs.join_all().await;
        }
        Case::MultiHeaders => {
            for i in 0..N {
                event_bus
                    .send_with_options(
                        &INPUT,
                        i,
                        DeliveryOptions::new()
                            .with_header("x", "1")
                            .with_header("y", "2")
                            .with_header("x", "3"),
                    )
                    .await
                    .unwrap();
            }
        }
        Case::Headers => {
            for i in 0..N {
                event_bus
                    .send_with_options(&INPUT, i, DeliveryOptions::new().with_header("x", "1"))
                    .await
                    .unwrap();
            }
        }
        Case::Payload1024 => {
            for i in 0..N {
                event_bus.send(&BYTES, [i as u8; 1024]).await.unwrap();
            }
        }
        _ => {
            for i in 0..N {
                event_bus.send(&INPUT, i).await.unwrap();
            }
        }
    }
}

async fn sample(case: Case) -> (f64, f64, u64) {
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .message_observation(case.mode())
        .build()
        .unwrap();
    let event_bus = vertx.event_bus();
    let reader = vertx.take_message_observer();
    let drain = reader.map(|mut reader| {
        tokio::spawn(async move {
            if case == Case::SlowReader {
                return Some(reader);
            }
            while reader.recv_batch().await.is_some() {}
            None
        })
    });
    let (tx, rx) = mpsc::channel(256);
    let mut confirmations = Vec::new();
    let count = if case == Case::Cold {
        100
    } else if matches!(
        case,
        Case::TwoConsumers | Case::Alternating | Case::AlternatingBound
    ) {
        2
    } else {
        1
    };
    if case == Case::Worker {
        let (end, done) = oneshot::channel();
        confirmations.push(done);
        vertx.deploy_worker(Worker(Some(end))).await.unwrap();
    } else {
        let (ready, start) = oneshot::channel();
        vertx
            .spawn(async move {
                let ctx = vertx_rs::EventLoopContext::try_current().unwrap();
                let bound_bus = ctx.vertx().event_bus();
                let mut confirmations = Vec::new();
                let mut native = Some(rx);
                for index in 0..count {
                    let (end, done) = oneshot::channel();
                    confirmations.push(done);
                    let mut finish = Some(end);
                    let mut next = index;
                    let name = format!("route-{index}");
                    let cold = MessageAddress::new(&name);
                    let address = if case == Case::Cold {
                        &cold
                    } else if matches!(case, Case::Alternating | Case::AlternatingBound)
                        && index == 1
                    {
                        &OTHER
                    } else {
                        &INPUT
                    };
                    match case {
                        Case::Mpsc => {
                            let mut rx = native.take().unwrap();
                            ctx.spawn(async move {
                                for i in 0..N {
                                    assert_eq!(rx.recv().await, Some(i));
                                }
                                finish.take().unwrap().send(()).unwrap();
                            })
                            .unwrap();
                        }
                        Case::SerialAsync => {
                            bound_bus
                                .consumer(address)
                                .unwrap()
                                .register(move |m| {
                                    let i = next;
                                    next += 1;
                                    let last = (next == N).then(|| finish.take().unwrap());
                                    async move {
                                        assert_eq!(m.into_body(), i);
                                        if let Some(done) = last {
                                            done.send(()).unwrap();
                                        }
                                        Ok(())
                                    }
                                })
                                .unwrap();
                        }
                        Case::Payload1024 => {
                            bound_bus
                                .consumer(&BYTES)
                                .unwrap()
                                .register(move |m| {
                                    assert_eq!(m.body()[1023], next as u8);
                                    next += 1;
                                    if next == N {
                                        finish.take().unwrap().send(()).unwrap();
                                    }
                                    Ok(())
                                })
                                .unwrap();
                        }
                        _ => {
                            let mut expected = [0, 1, 2, 3];
                            bound_bus
                                .consumer(address)
                                .unwrap()
                                .register(move |m| {
                                    let i = *m.body();
                                    if case == Case::FourProducers {
                                        assert_eq!(expected[i % 4], i);
                                        expected[i % 4] += 4;
                                    } else {
                                        assert_eq!(next, i);
                                    }
                                    if case == Case::Headers {
                                        assert_eq!(m.headers().get("x"), Some("1"));
                                    }
                                    if case == Case::MultiHeaders {
                                        assert!(m.headers().iter().eq([
                                            ("x", "1"),
                                            ("y", "2"),
                                            ("x", "3")
                                        ]));
                                    }
                                    next += count;
                                    if next >= N {
                                        finish.take().unwrap().send(()).unwrap();
                                    }
                                    Ok(())
                                })
                                .unwrap();
                        }
                    }
                }
                ready.send(confirmations).unwrap();
            })
            .unwrap();
        confirmations = start.await.unwrap();
    }
    let now = Instant::now();
    produce(&event_bus, case, tx).await;
    for done in confirmations {
        done.await.unwrap();
    }
    let rate = N as f64 / now.elapsed().as_secs_f64();
    let now = Instant::now();
    vertx.close().await.unwrap();
    let shutdown = now.elapsed().as_secs_f64() * 1e3;
    let lost = vertx.diagnostics_snapshot().dropped_message_observations;
    if let Some(drain) = drain {
        drop(drain.await.unwrap());
    }
    (rate, shutdown, lost)
}

fn report(name: &str, mut times: Vec<Duration>) {
    times.sort_unstable();
    let [p50, p95, p99] = [50, 95, 99].map(|p| times[times.len() * p / 100].as_secs_f64() * 1e6);
    println!("{name} p50={p50:.2} p95={p95:.2} p99={p99:.2} us");
}

async fn latency(limit: usize) {
    const ECHO: RequestAddress<usize, usize> = RequestAddress::new("echo");
    const TIMED: MessageAddress<Instant> = MessageAddress::new("timed");
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let (finish, done) = oneshot::channel();
    let (ready, start) = oneshot::channel();
    vertx
        .spawn(async move {
            let ctx = vertx_rs::EventLoopContext::try_current().unwrap();
            let bound_bus = ctx.vertx().event_bus();
            bound_bus
                .consumer(&ECHO)
                .unwrap()
                .max_concurrency(limit)
                .register(|request| async move {
                    let value = *request.body();
                    request.reply(value)
                })
                .unwrap();
            let mut finish = Some(finish);
            let mut times = Vec::with_capacity(N);
            bound_bus
                .consumer(&TIMED)
                .unwrap()
                .register(move |m| {
                    times.push(m.into_body().elapsed());
                    if times.len() == N {
                        finish
                            .take()
                            .unwrap()
                            .send(std::mem::take(&mut times))
                            .unwrap();
                    }
                    Ok(())
                })
                .unwrap();
            ready.send(()).unwrap();
        })
        .unwrap();
    start.await.unwrap();
    let event_bus = &vertx.event_bus();
    for _ in 0..N {
        event_bus.send(&TIMED, Instant::now()).await.unwrap();
    }
    report("send-to-handler", done.await.unwrap());
    let times = stream::iter(0..10000)
        .map(|i| async move {
            let t = Instant::now();
            assert_eq!(event_bus.request(&ECHO, i).await.unwrap(), i);
            t.elapsed()
        })
        .buffer_unordered(limit)
        .collect()
        .await;
    report(&format!("request/{limit}"), times);
    vertx.close().await.unwrap();
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    if cfg!(debug_assertions) {
        return;
    }
    support::subscriber();
    if std::env::args().any(|s| s == "broadcast") {
        if let Ok(profile) = std::env::var("VERTX_BENCH_PROFILE") {
            let headers = profile.parse().expect("number of headers");
            broadcast(2, headers, 2048).await;
            support::profile_pause();
            return;
        }
        for subscribers in [1, 2, 4] {
            for headers in [0, 1, 3] {
                for round in 0..6 {
                    let rate = tokio::time::timeout(
                        Duration::from_secs(30),
                        broadcast(subscribers, headers, 16_384),
                    )
                    .await
                    .unwrap();
                    println!(
                        "subscribers={subscribers} headers={headers} round={round} per_s={rate:.0}"
                    );
                }
            }
        }
        return;
    }
    if std::env::args().any(|s| s == "async") {
        for (pending, limit) in [(0, 1), (1, 1), (3, 1), (1, 16)] {
            for round in 0..6 {
                tokio::time::timeout(
                    Duration::from_secs(30),
                    async_latency(pending, limit, round),
                )
                .await
                .unwrap();
            }
        }
        return;
    }
    println!("case,per_s,shutdown_ms,observations_lost");
    let logging = std::env::args().any(|s| s == "logging");
    for case in [
        Case::Mpsc,
        Case::Stable,
        Case::Bound,
        Case::SerialAsync,
        Case::Worker,
        Case::FourProducers,
        Case::TwoConsumers,
        Case::Alternating,
        Case::AlternatingBound,
        Case::Cold,
        Case::Headers,
        Case::MultiHeaders,
        Case::Payload1024,
        Case::Sampled,
        Case::Full,
        Case::SlowReader,
    ] {
        if logging
            && !matches!(
                case,
                Case::Mpsc | Case::Stable | Case::Sampled | Case::Full | Case::SlowReader
            )
        {
            continue;
        }
        let mut values = Vec::new();
        for round in 0..6 {
            let row = tokio::time::timeout(Duration::from_secs(30), sample(case))
                .await
                .unwrap();
            if round > 0 {
                values.push(row);
            }
        }
        if std::env::var_os("VERTX_BENCH_RAW").is_some() {
            println!("{case:?} {values:?}");
        }
        values.sort_by(|a, b| a.0.total_cmp(&b.0));
        let (rate, _, lost) = values[2];
        values.sort_by(|a, b| a.1.total_cmp(&b.1));
        let shutdown = values[2].1;
        println!("{case:?},{rate:.0},{shutdown:.3},{lost}");
    }
    if logging {
        return;
    }
    for limit in [1, 16] {
        latency(limit).await;
    }
}

const TIMED: MessageAddress<(usize, Instant)> = MessageAddress::new("async");

struct TimedConsumer {
    pending: usize,
    limit: usize,
    times: Option<oneshot::Sender<Vec<Duration>>>,
}

impl Verticle for TimedConsumer {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        use std::{cell::RefCell, rc::Rc, task::Poll};
        let pending = self.pending;
        let state = Rc::new(RefCell::new((Vec::with_capacity(N), self.times.take())));
        let mut next = 0;
        ctx.vertx()
            .event_bus()
            .consumer(&TIMED)?
            .max_concurrency(self.limit)
            .register_local(move |message| {
                let (i, start) = message.into_body();
                assert_eq!(i, next);
                next += 1;
                let state = state.clone();
                async move {
                    let mut remaining = pending;
                    std::future::poll_fn(|cx| {
                        if remaining == 0 {
                            return Poll::Ready(());
                        }
                        remaining -= 1;
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    })
                    .await;
                    let mut state = state.borrow_mut();
                    state.0.push(start.elapsed());
                    if state.0.len() == N {
                        let tx = state.1.take().unwrap();
                        tx.send(std::mem::take(&mut state.0)).unwrap();
                    }
                    Ok(())
                }
            })?;
        Ok(())
    }
}

// Poll a real pending future with the consumer's waker. A self-wake lets us
// isolate the cost of suspension without measuring a timer or another thread.
async fn async_latency(pending: usize, limit: usize, round: usize) {
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let (tx, rx) = oneshot::channel();
    vertx
        .deploy(TimedConsumer {
            pending,
            limit,
            times: Some(tx),
        })
        .await
        .unwrap();
    let event_bus = vertx.event_bus();
    let start = Instant::now();
    for i in 0..N {
        event_bus.send(&TIMED, (i, Instant::now())).await.unwrap();
    }
    let times = rx.await.unwrap();
    let rate = N as f64 / start.elapsed().as_secs_f64();
    report(
        &format!("pending={pending} limit={limit} round={round} per_s={rate:.0}"),
        times,
    );
    vertx.close().await.unwrap();
}

// Buffer a complete burst before draining. Every selected subscription must
// receive every message, so a faster result cannot come from dropping work.
async fn broadcast(subscribers: usize, headers: usize, n: usize) -> f64 {
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let event_bus = vertx.event_bus();
    const ENTRIES: [(&str, &str); 3] = [("x", "1"), ("y", "2"), ("x", "3")];
    let entries = &ENTRIES[..headers];
    let (ready, start) = oneshot::channel();
    let (finished, wait) = oneshot::channel();
    let drain = vertx
        .spawn(async move {
            let mut inboxes = {
                let ctx = vertx_rs::EventLoopContext::try_current().unwrap();
                (0..subscribers)
                    .map(|_| {
                        ctx.vertx()
                            .event_bus()
                            .receiver_with_capacity(&INPUT, n)
                            .unwrap()
                    })
                    .collect::<Vec<_>>()
            };
            ready.send(()).unwrap();
            wait.await.unwrap();
            for inbox in &mut inboxes {
                for i in 0..n {
                    let message = inbox.recv().await.unwrap().unwrap();
                    assert_eq!(*message.body(), i);
                    assert!(message.headers().iter().eq(entries.iter().copied()));
                }
            }
        })
        .unwrap();
    start.await.unwrap();
    let start = Instant::now();
    for i in 0..n {
        let mut options = DeliveryOptions::new();
        for &(key, value) in entries {
            options = options.with_header(key, value);
        }
        let report = event_bus.publish_with_options(&INPUT, i, options).unwrap();
        assert_eq!((report.enqueued, report.dropped), (subscribers, 0));
    }
    finished.send(()).unwrap();
    drain.await.unwrap();
    let rate = n as f64 / start.elapsed().as_secs_f64();
    vertx.close().await.unwrap();
    rate
}
