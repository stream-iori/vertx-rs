//! Supplemental scenarios. No percentage gate here: see the messaging bench.
use futures::{StreamExt, stream};
use std::num::NonZeroU32;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};
use vertx_rs::{
    Result, VertxRuntime, WorkerVerticle,
    eventbus::EventBus,
    eventbus::MessageAddress,
    eventbus::RequestAddress,
    eventbus::{ConsumerOptions, DeliveryOptions, MessageTracing},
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
    Payload1024,
    Sampled,
    Full,
    SlowReader,
}

impl Case {
    fn mode(self) -> MessageTracing {
        match self {
            Self::Sampled => MessageTracing::Sampled {
                every: NonZeroU32::new(1024).unwrap(),
            },
            Self::Full | Self::SlowReader => MessageTracing::Full,
            _ => MessageTracing::Off,
        }
    }
}

struct Worker(Option<oneshot::Sender<()>>);

impl WorkerVerticle for Worker {
    async fn start(&mut self, vx: &vertx_rs::WorkerContext) -> Result<()> {
        let mut finish = self.0.take();
        let mut next = 0;
        vx.consumer(&INPUT)?.handler(move |message| {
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

async fn produce(bus: &EventBus, case: Case, tx: mpsc::Sender<usize>) {
    match case {
        Case::Mpsc => {
            for i in 0..N {
                tx.send(i).await.unwrap();
            }
        }
        Case::Bound => {
            let sender = bus.sender(&INPUT);
            for i in 0..N {
                sender.send(i).await.unwrap();
            }
        }
        Case::Alternating => {
            for i in 0..N {
                bus.send(if i % 2 == 0 { &INPUT } else { &OTHER }, i)
                    .await
                    .unwrap();
            }
        }
        Case::FourProducers => {
            let mut jobs = tokio::task::JoinSet::new();
            for id in 0..4 {
                let bus = bus.clone();
                jobs.spawn(async move {
                    for i in (id..N).step_by(4) {
                        bus.send(&INPUT, i).await.unwrap();
                    }
                });
            }
            jobs.join_all().await;
        }
        Case::Headers => {
            for i in 0..N {
                bus.send_with(&INPUT, i, DeliveryOptions::new().header("x", "1"))
                    .await
                    .unwrap();
            }
        }
        Case::Payload1024 => {
            for i in 0..N {
                bus.send(&BYTES, [i as u8; 1024]).await.unwrap();
            }
        }
        _ => {
            for i in 0..N {
                bus.send(&INPUT, i).await.unwrap();
            }
        }
    }
}

async fn sample(case: Case) -> (f64, f64, u64) {
    let rt = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .message_tracing(case.mode())
        .build()
        .unwrap();
    let vx = rt.vertx();
    let bus = vx.event_bus();
    let reader = rt.take_message_traces();
    let drain = reader.map(|mut reader| {
        tokio::spawn(async move {
            if case == Case::SlowReader {
                return Some(reader);
            }
            while reader.recv().await.is_some() {}
            None
        })
    });
    let (tx, rx) = mpsc::channel(256);
    let mut confirmations = Vec::new();
    let count = if matches!(case, Case::TwoConsumers | Case::Alternating) {
        2
    } else {
        1
    };
    if case == Case::Worker {
        let (end, done) = oneshot::channel();
        confirmations.push(done);
        vx.deploy_worker(Worker(Some(end))).await.unwrap();
    } else {
        let (ready, start) = oneshot::channel();
        vx.spawn(async move {
            let v = vertx_rs::LocalContext::try_current().unwrap();
            let router = &v;
            let mut confirmations = Vec::new();
            let mut native = Some(rx);
            for index in 0..count {
                let (end, done) = oneshot::channel();
                confirmations.push(done);
                let mut finish = Some(end);
                let mut next = index;
                let address = if case == Case::Alternating && index == 1 {
                    &OTHER
                } else {
                    &INPUT
                };
                match case {
                    Case::Mpsc => {
                        let mut rx = native.take().unwrap();
                        v.spawn(async move {
                            for i in 0..N {
                                assert_eq!(rx.recv().await, Some(i));
                            }
                            finish.take().unwrap().send(()).unwrap();
                        })
                        .unwrap();
                    }
                    Case::SerialAsync => {
                        router
                            .consumer(address)
                            .unwrap()
                            .handler(move |m| {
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
                        router
                            .consumer(&BYTES)
                            .unwrap()
                            .handler(move |m| {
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
                        router
                            .consumer(address)
                            .unwrap()
                            .handler(move |m| {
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
    produce(&bus, case, tx).await;
    for done in confirmations {
        done.await.unwrap();
    }
    let rate = N as f64 / now.elapsed().as_secs_f64();
    let now = Instant::now();
    rt.close().await.unwrap();
    let shutdown = now.elapsed().as_secs_f64() * 1e3;
    let lost = vx.diagnostics().dropped_message_traces;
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
    let rt = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vx = rt.vertx();
    let (finish, done) = oneshot::channel();
    let (ready, start) = oneshot::channel();
    vx.spawn(async move {
        let v = vertx_rs::LocalContext::try_current().unwrap();
        let bus = &v;
        bus.respond_with(
            &ECHO,
            ConsumerOptions::new().with_max_in_flight(limit),
            |i| async move { i },
        )
        .unwrap();
        let mut finish = Some(finish);
        let mut times = Vec::with_capacity(N);
        bus.consumer(&TIMED)
            .unwrap()
            .handler(move |m| {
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
    let bus = &vx.event_bus();
    for _ in 0..N {
        bus.send(&TIMED, Instant::now()).await.unwrap();
    }
    report("send-to-handler", done.await.unwrap());
    let times = stream::iter(0..10000)
        .map(|i| async move {
            let t = Instant::now();
            assert_eq!(bus.request(&ECHO, i).await.unwrap(), i);
            t.elapsed()
        })
        .buffer_unordered(limit)
        .collect()
        .await;
    report(&format!("request/{limit}"), times);
    rt.close().await.unwrap();
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    if cfg!(debug_assertions) {
        return;
    }
    println!("case,per_s,shutdown_ms,observations_lost");
    for case in [
        Case::Mpsc,
        Case::Stable,
        Case::Bound,
        Case::SerialAsync,
        Case::Worker,
        Case::FourProducers,
        Case::TwoConsumers,
        Case::Alternating,
        Case::Headers,
        Case::Payload1024,
        Case::Sampled,
        Case::Full,
        Case::SlowReader,
    ] {
        let mut values = Vec::new();
        for round in 0..6 {
            let row = tokio::time::timeout(Duration::from_secs(30), sample(case))
                .await
                .unwrap();
            if round > 0 {
                values.push(row);
            }
        }
        values.sort_by(|a, b| a.0.total_cmp(&b.0));
        let (rate, _, lost) = values[2];
        values.sort_by(|a, b| a.1.total_cmp(&b.1));
        let shutdown = values[2].1;
        println!("{case:?},{rate:.0},{shutdown:.3},{lost}");
    }
    for limit in [1, 16] {
        latency(limit).await;
    }
}
