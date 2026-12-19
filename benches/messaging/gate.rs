use std::time::Instant;
use tokio::sync::{mpsc, oneshot};
use vertx_rs::Vertx;
use vertx_rs::eventbus::MessageAddress;

const N: usize = 150_000;
const INPUT: MessageAddress<usize> = MessageAddress::new("input");

#[derive(Clone, Copy, Debug)]
enum Path {
    Tokio,
    Receiver,
    Handler,
    Ready,
}

async fn throughput(path: Path, n: usize) -> f64 {
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let event_bus = vertx.event_bus();
    let (tx, mut rx) = mpsc::channel(256);
    let (ready, start) = oneshot::channel();
    let (finish, done) = oneshot::channel();
    vertx
        .spawn(async move {
            let ctx = vertx_rs::EventLoopContext::try_current().unwrap();
            let bound_bus = ctx.vertx().event_bus();
            match path {
                Path::Tokio => {
                    ctx.spawn(async move {
                        for i in 0..n {
                            assert_eq!(rx.recv().await, Some(i));
                        }
                        finish.send(()).unwrap();
                    })
                    .unwrap();
                }
                Path::Receiver => {
                    let mut inbox = bound_bus.register_receiver(&INPUT).unwrap();
                    ctx.spawn(async move {
                        for i in 0..n {
                            assert_eq!(inbox.recv().await.unwrap().unwrap().into_body(), i);
                        }
                        finish.send(()).unwrap();
                    })
                    .unwrap();
                }
                Path::Ready => {
                    let mut finish = Some(finish);
                    let mut next = 0;
                    bound_bus
                        .consumer(&INPUT)
                        .unwrap()
                        .register(move |m| {
                            let expected = next;
                            next += 1;
                            let done = (next == n).then(|| finish.take().unwrap());
                            async move {
                                assert_eq!(m.into_body(), expected);
                                if let Some(done) = done {
                                    done.send(()).unwrap();
                                }
                                Ok(())
                            }
                        })
                        .unwrap();
                }
                Path::Handler => {
                    let mut finish = Some(finish);
                    let mut next = 0;
                    bound_bus
                        .consumer(&INPUT)
                        .unwrap()
                        .register(move |m| {
                            assert_eq!(m.into_body(), next);
                            next += 1;
                            if next == n {
                                finish.take().unwrap().send(()).unwrap();
                            }
                            Ok(())
                        })
                        .unwrap();
                }
            }
            ready.send(()).unwrap();
        })
        .unwrap();
    start.await.unwrap();
    let now = Instant::now();
    match path {
        Path::Tokio => {
            for i in 0..n {
                tx.send(i).await.unwrap();
            }
        }
        Path::Receiver | Path::Handler | Path::Ready => {
            for i in 0..n {
                event_bus.send(&INPUT, i).await.unwrap();
            }
        }
    }
    done.await.unwrap();
    let rate = n as f64 / now.elapsed().as_secs_f64();
    vertx.close().await.unwrap();
    rate
}

async fn compare<const K: usize>(paths: [Path; K]) -> [f64; K] {
    let mut values = [[0.; 11]; K];
    for round in 0..13 {
        for offset in 0..K {
            let i = (round + offset) % K;
            let rate = throughput(paths[i], N).await;
            if round >= 2 {
                values[i][round - 2] = rate;
            }
        }
    }
    std::array::from_fn(|i| {
        let mut samples = values[i];
        if std::env::var_os("VERTX_BENCH_RAW").is_some() {
            println!("{:?} per_s={samples:?}", paths[i]);
        }
        samples.sort_unstable_by(f64::total_cmp);
        samples[5]
    })
}

pub(super) async fn explore() {
    if let Ok(path) = std::env::var("VERTX_BENCH_PROFILE") {
        let path = match path.as_str() {
            "receiver" => Path::Receiver,
            "handler" => Path::Handler,
            "ready" => Path::Ready,
            "tokio" => Path::Tokio,
            _ => panic!("unknown profile {path}"),
        };
        println!("{path:?} {:.0}/s", throughput(path, 2048).await);
        super::support::profile_pause();
        return;
    }
    let [m, r, h, a] = compare([Path::Tokio, Path::Receiver, Path::Handler, Path::Ready]).await;
    println!(
        "mpsc={m:.0}/s receiver={r:.0}/s ({:.2}%) handler={h:.0}/s ({:.2}%) ready={a:.0}/s ({:.2}%)",
        r / m * 100.,
        h / m * 100.,
        a / m * 100.
    );
}

pub(super) async fn run() -> bool {
    let [m, r, h] = compare([Path::Tokio, Path::Receiver, Path::Handler]).await;
    println!(
        "mpsc={m:.0}/s receiver={r:.0}/s ({:.2}%) handler={h:.0}/s ({:.2}%)",
        r / m * 100.,
        h / m * 100.
    );
    r >= 0.80 * m && h >= 0.80 * m
}
