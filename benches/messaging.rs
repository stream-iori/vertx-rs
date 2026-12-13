//! One application producer, one EventLoop consumer. Run with cargo bench --bench messaging.
#[path = "messaging/gate.rs"]
mod gate;
mod support;
use futures::{StreamExt, stream};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{Notify, mpsc, oneshot};
use vertx_rs::{
    VertxRuntime, diagnostics::DiagnosticsOptions, eventbus::ConsumerOptions,
    eventbus::MessageAddress, eventbus::RequestAddress,
};

const N: usize = 20_000;
const REQUESTS: usize = 2_000;
const HANDLER: MessageAddress<usize> = MessageAddress::new("handler");
const PULL: MessageAddress<usize> = MessageAddress::new("pull");
const BLOCKED: MessageAddress<usize> = MessageAddress::new("blocked");
const ECHO: RequestAddress<usize, usize> = RequestAddress::new("echo");

async fn sample(enabled: bool, limit: usize) -> [f64; 5] {
    let rt = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .diagnostics(DiagnosticsOptions {
            enabled,
            ..Default::default()
        })
        .build()
        .unwrap();
    let vertx = rt.vertx();
    let bus = vertx.event_bus();
    let (tx, mut rx) = mpsc::channel(256);
    let (ready, start) = oneshot::channel();
    let (finish, mut done) = mpsc::unbounded_channel();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let gate = release.clone();
    let blocked = entered.clone();
    vertx
        .spawn(async move {
            let v = vertx_rs::EventLoopContext::try_current().unwrap();
            let router = &v;
            let complete = finish.clone();
            v.spawn(async move {
                for i in 0..N {
                    assert_eq!(rx.recv().await, Some(i));
                }
                complete.send(()).unwrap();
            })
            .unwrap();
            // Pull consumer
            let mut inbox = router.event_bus().subscribe(&PULL).unwrap();
            let complete = finish.clone();
            v.spawn(async move {
                for i in 0..N {
                    assert_eq!(inbox.recv().await.unwrap().unwrap().into_body(), i);
                }
                complete.send(()).unwrap();
            })
            .unwrap();
            // Managed consumer
            let serial = ConsumerOptions::new().with_max_concurrency(1);
            let mut next = 0;
            router
                .event_bus()
                .consumer(&HANDLER)
                .unwrap()
                .options(serial.clone())
                .register(move |m| {
                    assert_eq!(next, m.into_body());
                    next += 1;
                    if next == N {
                        finish.send(()).unwrap();
                    }
                    Ok(())
                })
                .unwrap();
            router
                .event_bus()
                .request_consumer(&ECHO)
                .unwrap()
                .max_concurrency(limit)
                .register(|q| {
                    let n = *q.body();
                    q.reply(n)
                })
                .unwrap();
            router
                .event_bus()
                .consumer(&BLOCKED)
                .unwrap()
                .options(serial.with_queue_capacity(1))
                .register(move |m| {
                    let gate = gate.clone();
                    let entered = blocked.clone();
                    async move {
                        if m.into_body() == 0 {
                            entered.notify_one();
                            gate.notified().await;
                        }
                        Ok(())
                    }
                })
                .unwrap();
            ready.send(()).unwrap();
        })
        .unwrap();
    start.await.unwrap();
    let started = Instant::now();
    for i in 0..N {
        tx.send(i).await.unwrap();
    }
    done.recv().await.unwrap();
    let native = N as f64 / started.elapsed().as_secs_f64();
    let started = Instant::now();
    for i in 0..N {
        bus.send(&HANDLER, i).await.unwrap();
    }
    done.recv().await.unwrap();
    let handler = N as f64 / started.elapsed().as_secs_f64();
    // Pull measurement
    let started = Instant::now();
    for i in 0..N {
        bus.send(&PULL, i).await.unwrap();
    }
    done.recv().await.unwrap();
    let pull = N as f64 / started.elapsed().as_secs_f64();
    // Request measurement
    let router = &bus;
    let total = stream::iter(0..REQUESTS)
        .map(|i| async move {
            let start = Instant::now();
            assert_eq!(router.request(&ECHO, i).await.unwrap(), i);
            start.elapsed()
        })
        .buffer_unordered(limit)
        .fold(Duration::ZERO, |sum, t| async move { sum + t })
        .await;
    bus.send(&BLOCKED, 0).await.unwrap();
    entered.notified().await;
    bus.send(&BLOCKED, 1).await.unwrap();
    let started = Instant::now();
    for i in 0..N {
        let mut waiting = std::pin::pin!(bus.send(&BLOCKED, i));
        assert!(futures::poll!(&mut waiting).is_pending());
    }
    let cancel = started.elapsed().as_secs_f64() * 1e9 / N as f64;
    let stats = vertx.diagnostics_snapshot();
    assert_eq!(stats.reserved_slots + stats.waiting_senders, 0);
    release.notify_one();
    rt.close().await.unwrap();
    [
        native,
        handler,
        pull,
        total.as_secs_f64() * 1e6 / REQUESTS as f64,
        cancel,
    ]
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    if cfg!(debug_assertions) {
        return;
    }
    if std::env::args().any(|s| s == "explore") {
        support::subscriber();
        tokio::time::timeout(Duration::from_secs(120), gate::explore())
            .await
            .expect("exploratory benchmark stalled");
        return;
    }
    let passed = tokio::time::timeout(Duration::from_secs(60), gate::run())
        .await
        .expect("messaging gate stalled");
    if std::env::args().any(|s| s == "gate") {
        assert!(passed, "throughput below 80%");
        return;
    }
    println!(
        "diagnostics,concurrency,mpsc_per_s,handler_per_s,receiver_per_s,request_us,cancel_ns"
    );
    for enabled in [false, true] {
        for limit in [1, 16] {
            let mut values = [[0.; 5]; 5];
            for round in 0..=5 {
                let row = tokio::time::timeout(Duration::from_secs(30), sample(enabled, limit))
                    .await
                    .unwrap();
                if round > 0 {
                    for (column, value) in values.iter_mut().zip(row) {
                        column[round - 1] = value;
                    }
                }
            }
            if std::env::var_os("VERTX_BENCH_RAW").is_some() {
                println!("{enabled}/{limit} {values:?}");
            }
            let [m, h, p, r, c] = values.map(|mut v| {
                v.sort_unstable_by(f64::total_cmp);
                v[2]
            });
            println!("{enabled},{limit},{m:.0},{h:.0},{p:.0},{r:.2},{c:.0}");
        }
    }
}
