use std::time::Instant;
use tokio::sync::{mpsc, oneshot};
use vertx_rs::{VertxRuntime, eventbus::MessageAddress};

const N: usize = 150_000;
const INPUT: MessageAddress<usize> = MessageAddress::new("input");

#[derive(Clone, Copy)]
enum Path {
    Tokio,
    Receiver,
    Handler,
}

async fn throughput(path: Path) -> f64 {
    let rt = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    let vx = rt.vertx();
    let bus = vx.event_bus();
    let (tx, mut rx) = mpsc::channel(256);
    let (ready, start) = oneshot::channel();
    let (finish, done) = oneshot::channel();
    vx.spawn(async move {
        let v = vertx_rs::LocalContext::try_current().unwrap();
        let router = &v;
        match path {
            Path::Tokio => {
                v.spawn(async move {
                    for i in 0..N {
                        assert_eq!(rx.recv().await, Some(i));
                    }
                    finish.send(()).unwrap();
                })
                .unwrap();
            }
            Path::Receiver => {
                let mut inbox = router.subscribe(&INPUT).unwrap();
                v.spawn(async move {
                    for i in 0..N {
                        assert_eq!(inbox.recv().await.unwrap().unwrap().into_body(), i);
                    }
                    finish.send(()).unwrap();
                })
                .unwrap();
            }
            Path::Handler => {
                let mut finish = Some(finish);
                let mut next = 0;
                router
                    .consumer(&INPUT)
                    .unwrap()
                    .handler(move |m| {
                        assert_eq!(m.into_body(), next);
                        next += 1;
                        if next == N {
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
            for i in 0..N {
                tx.send(i).await.unwrap();
            }
        }
        Path::Receiver | Path::Handler => {
            for i in 0..N {
                bus.send(&INPUT, i).await.unwrap();
            }
        }
    }
    done.await.unwrap();
    let rate = N as f64 / now.elapsed().as_secs_f64();
    rt.close().await.unwrap();
    rate
}

pub(super) async fn run() -> bool {
    let paths = [Path::Tokio, Path::Receiver, Path::Handler];
    let mut values = [[0.; 11]; 3];
    for round in 0..13 {
        for offset in 0..3 {
            let i = (round + offset) % 3;
            let rate = throughput(paths[i]).await;
            if round >= 2 {
                values[i][round - 2] = rate;
            }
        }
    }
    let [m, r, h] = values.map(|mut samples| {
        samples.sort_unstable_by(f64::total_cmp);
        samples[5]
    });
    println!(
        "mpsc={m:.0}/s receiver={r:.0}/s ({:.2}%) handler={h:.0}/s ({:.2}%)",
        r / m * 100.,
        h / m * 100.
    );
    r >= 0.80 * m && h >= 0.80 * m
}
