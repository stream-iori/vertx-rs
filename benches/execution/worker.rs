//! Exercise a fixed pool with both fewer and more runnable contexts than threads.
use std::time::{Duration, Instant};
use tokio::sync::oneshot;
use vertx_rs::eventbus::MessageAddress;
use vertx_rs::runtime::BlockingPoolOptions;
use vertx_rs::{ContextHandle, Result, Vertx, WorkerContext, WorkerVerticle};

const N: usize = 1500;

struct Lane {
    address: String,
    handle_sender: oneshot::Sender<ContextHandle>,
    done: oneshot::Sender<()>,
}

struct Worker(Option<Lane>);
impl WorkerVerticle for Worker {
    async fn start(&mut self, ctx: &WorkerContext) -> Result<()> {
        let lane = self.0.take().unwrap();
        let mut next = 0;
        let mut done = Some(lane.done);
        ctx.vertx()
            .event_bus()
            .consumer(&MessageAddress::<usize>::new(&lane.address))?
            .register(move |message| {
                assert_eq!(message.into_body(), next);
                next += 1;
                if next == N {
                    done.take().unwrap().send(()).unwrap();
                }
                Ok(())
            })?;
        lane.handle_sender.send(ctx.handle()).ok().unwrap();
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Case {
    Short,
    Wake,
    Mixed,
    Saturated,
    Consumer,
}

async fn sample(workers: usize, contexts: usize, case: Case) -> (f64, Duration, Duration) {
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(workers)
        .default_blocking_pool(if case == Case::Saturated {
            BlockingPoolOptions::new(1, 1)
        } else {
            BlockingPoolOptions::new(workers, N * contexts)
        })
        .build()
        .unwrap();
    let event_bus = vertx.event_bus();
    let mut lanes = Vec::new();
    for i in 0..contexts {
        let address = format!("lane-{i}");
        let (handle_sender, ready) = oneshot::channel();
        let (done, end) = oneshot::channel();
        vertx
            .deploy_worker(Worker(Some(Lane {
                address: address.clone(),
                handle_sender,
                done,
            })))
            .await
            .unwrap();
        lanes.push((ready.await.unwrap(), address, end));
    }
    // Keep the only blocking thread occupied until all Worker Futures complete.
    let blocker = if case == Case::Saturated {
        let (entered, ready) = oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let job = vertx
            .spawn_blocking(move || {
                entered.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(25)).unwrap();
            })
            .unwrap();
        ready.await.unwrap();
        assert!(matches!(
            vertx.spawn_blocking(|| ()),
            Err(vertx_rs::VertxError::Overloaded { .. })
        ));
        Some((release, job))
    } else {
        None
    };
    let mut tasks = Vec::with_capacity(N * contexts);
    let mut waits = vec![Vec::with_capacity(N); contexts];
    let start = Instant::now();
    for i in 0..N {
        for (context_handle, address, _) in &lanes {
            if case == Case::Consumer {
                event_bus
                    .send(&MessageAddress::new(address), i)
                    .await
                    .unwrap();
                continue;
            }
            let submitted = Instant::now();
            let task = if case == Case::Mixed && i % 16 == 0 {
                context_handle.spawn_blocking(move || (i, submitted.elapsed()))
            } else {
                context_handle.spawn(async move {
                    let delay = submitted.elapsed();
                    if case == Case::Wake {
                        tokio::task::yield_now().await;
                    }
                    (i, delay)
                })
            };
            tasks.push(task.unwrap());
        }
    }
    if case == Case::Consumer {
        for (_, _, end) in lanes {
            end.await.unwrap();
        }
    }
    for (index, task) in tasks.into_iter().enumerate() {
        let (i, delay) = task.await.unwrap();
        assert_eq!(i, index / contexts);
        waits[index % contexts].push(delay);
    }
    let rate = (contexts * N) as f64 / start.elapsed().as_secs_f64();
    if let Some((release, job)) = blocker {
        release.send(()).unwrap();
        job.await.unwrap();
    }
    let closing = Instant::now();
    vertx.close().await.unwrap();
    let close = closing.elapsed();
    let worst = waits
        .iter_mut()
        .filter(|v| !v.is_empty())
        .map(|v| {
            v.sort_unstable();
            v[v.len() * 99 / 100]
        })
        .max()
        .unwrap_or_default();
    (rate, worst, close)
}

pub(super) async fn run() {
    println!("workers,contexts,case,per_s,min,max,worst_context_p99_us,close_us");
    for workers in [1, 4, 20] {
        for contexts in [1, 4, workers + 1] {
            for case in [
                Case::Short,
                Case::Wake,
                Case::Mixed,
                Case::Saturated,
                Case::Consumer,
            ] {
                let mut rows = Vec::new();
                for round in 0..6 {
                    let row = tokio::time::timeout(
                        Duration::from_secs(30),
                        sample(workers, contexts, case),
                    )
                    .await
                    .unwrap();
                    if round > 0 {
                        rows.push(row);
                    }
                }
                if std::env::var_os("VERTX_BENCH_RAW").is_some() {
                    println!("{workers}/{contexts}/{case:?} {rows:?}");
                }
                rows.sort_by(|a, b| a.0.total_cmp(&b.0));
                let (rate, min, max) = (rows[2].0, rows[0].0, rows[4].0);
                rows.sort_by_key(|r| r.1);
                let wait = if case == Case::Consumer {
                    String::new()
                } else {
                    rows[2].1.as_micros().to_string()
                };
                rows.sort_by_key(|r| r.2);
                println!(
                    "{workers},{contexts},{case:?},{rate:.0},{min:.0},{max:.0},{wait},{}",
                    rows[2].2.as_micros()
                );
            }
        }
    }
}
