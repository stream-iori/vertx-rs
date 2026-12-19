//! Measures managed task admission (including EventBus commands), snapshots, and cleanup.

#[path = "runtime/probes.rs"]
mod probes;
mod support;
use std::hint::black_box;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, watch};
use vertx_rs::diagnostics::DiagnosticsOptions;
use vertx_rs::eventbus::RequestAddress;
use vertx_rs::runtime::ShutdownOptions;
use vertx_rs::task::TaskHandle;
use vertx_rs::{Result, Verticle, Vertx};

const WARMUPS: usize = 2;
const SAMPLES: usize = 7;
const SNAPSHOTS: u32 = 128;

type ControlAddress<'a> = RequestAddress<'a, Command, Vec<TaskHandle<()>>>;

enum Command {
    StartTasks(usize),
    StartSampling,
}

struct Runner {
    address: String,
    ready: Arc<Semaphore>,
    wait: watch::Receiver<bool>,
    sampling: Arc<Semaphore>,
    churn: Arc<AtomicBool>,
}

impl Verticle for Runner {
    async fn start(&mut self, ctx: &vertx_rs::EventLoopContext) -> Result<()> {
        let address = ControlAddress::new(&self.address);

        let (ready, wait) = (self.ready.clone(), self.wait.clone());
        let (sampling, churn) = (self.sampling.clone(), self.churn.clone());
        ctx.vertx()
            .event_bus()
            .consumer(&address)?
            .register(move |request| {
                let ctx = vertx_rs::EventLoopContext::try_current()?;
                let handles = match *request.body() {
                    Command::StartTasks(count) => (0..count)
                        .map(|_| {
                            let mut wait = wait.clone();
                            let ready = ready.clone();
                            ctx.spawn(async move {
                                ready.add_permits(1);
                                wait.wait_for(|released| *released).await.unwrap();
                            })
                        })
                        .collect::<Result<Vec<_>>>()?,
                    Command::StartSampling => {
                        let sampling = sampling.clone();
                        let churn = churn.clone();
                        let task = ctx.spawn(async move {
                            sampling.add_permits(1);
                            while churn.load(Ordering::Relaxed) {
                                tokio::task::yield_now().await;
                            }
                        })?;
                        vec![task]
                    }
                };
                request.reply(handles)
            })?;
        Ok(())
    }
}

fn modes() -> [(&'static str, DiagnosticsOptions); 3] {
    [
        ("off", DiagnosticsOptions::default().with_enabled(false)),
        ("default", DiagnosticsOptions::default()),
        (
            "detail",
            DiagnosticsOptions::default()
                .with_task_details(true)
                .with_queue_details(true),
        ),
    ]
}

async fn sample(loops: usize, options: DiagnosticsOptions, tasks: usize) -> [Duration; 4] {
    let vertx = Vertx::builder()
        .event_loop_threads(loops)
        .worker_threads(1)
        .shutdown_options(
            ShutdownOptions::default().with_task_drain_timeout(Duration::from_secs(5)),
        )
        .diagnostics(options)
        .build()
        .unwrap();
    let ready = Arc::new(Semaphore::new(0));
    let (release, wait) = watch::channel(false);
    let sampling = Arc::new(Semaphore::new(0));
    let churn = Arc::new(AtomicBool::new(true));
    let routes: Vec<_> = (0..loops)
        .map(|index| format!("bench.loop.{index}"))
        .collect();
    let mut deployments = Vec::with_capacity(loops);
    for address in &routes {
        let runner = Runner {
            address: address.clone(),
            ready: ready.clone(),
            wait: wait.clone(),
            sampling: sampling.clone(),
            churn: churn.clone(),
        };
        deployments.push(vertx.deploy(runner).await.unwrap());
    }

    let event_bus = vertx.event_bus();
    let addresses: Vec<_> = routes
        .iter()
        .map(|route| ControlAddress::new(route))
        .collect();
    let started = Instant::now();
    let commands = addresses.iter().enumerate().map(|(index, address)| {
        let count = tasks / loops + usize::from(index < tasks % loops);
        event_bus.request(address, Command::StartTasks(count))
    });
    let handles = futures::future::try_join_all(commands).await.unwrap();
    ready
        .acquire_many(tasks.try_into().unwrap())
        .await
        .unwrap()
        .forget();
    let submit = started.elapsed();

    let commands = addresses
        .iter()
        .map(|address| event_bus.request(address, Command::StartSampling));
    let sampling_tasks = futures::future::try_join_all(commands).await.unwrap();
    sampling
        .acquire_many(loops.try_into().unwrap())
        .await
        .unwrap()
        .forget();
    let started = Instant::now();
    for _ in 0..SNAPSHOTS {
        black_box(vertx.diagnostics_snapshot());
    }
    let snapshot = started.elapsed() / SNAPSHOTS;
    churn.store(false, Ordering::Relaxed);
    for task in sampling_tasks.into_iter().flatten() {
        task.await.unwrap();
    }

    let started = Instant::now();
    release.send_replace(true);
    for task in handles.into_iter().flatten() {
        task.await.unwrap();
    }
    let cleanup = started.elapsed();

    let started = Instant::now();
    for group in deployments {
        group.stop().await.unwrap();
    }
    vertx.close().await.unwrap();
    [submit, snapshot, cleanup, started.elapsed()]
}

fn main() {
    if cfg!(debug_assertions) {
        return;
    }
    support::subscriber();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        if std::env::args().any(|arg| arg == "drivers") {
            return tokio::time::timeout(Duration::from_secs(120), probes::drivers())
                .await
                .unwrap();
        }
        if std::env::args().any(|arg| arg == "dispatch") {
            for (producers, burst, close) in [
                (1, 16, false),
                (1, 10000, false),
                (4, 10000, false),
                (4, 10000, true),
            ] {
                for _ in 0..6 {
                    tokio::time::timeout(
                        Duration::from_secs(30),
                        probes::dispatch(producers, burst, close),
                    )
                    .await
                    .unwrap();
                }
            }
            return;
        }
        println!("loops,diagnostics,tasks,submit_ms,snapshot_us,cleanup_ms,stop_close_ms");
        for loops in [1, 2, 4] {
            for (mode, options) in modes() {
                for tasks in [1_000, 10_000] {
                    let mut measurements = [[Duration::ZERO; SAMPLES]; 4];
                    for round in 0..(WARMUPS + SAMPLES) {
                        let values = tokio::time::timeout(
                            Duration::from_secs(30),
                            sample(loops, options.clone(), tasks),
                        )
                        .await
                        .unwrap();
                        if round >= WARMUPS {
                            for (results, value) in measurements.iter_mut().zip(values) {
                                results[round - WARMUPS] = value;
                            }
                        }
                    }
                    if std::env::var_os("VERTX_BENCH_RAW").is_some() {
                        println!("{loops}/{mode}/{tasks} {measurements:?}");
                    }
                    let [submit, snapshot, cleanup, close] = measurements.map(|mut values| {
                        values.sort_unstable();
                        values[SAMPLES / 2].as_secs_f64()
                    });
                    println!(
                        "{loops},{mode},{tasks},{:.3},{:.3},{:.3},{:.3}",
                        submit * 1e3,
                        snapshot * 1e6,
                        cleanup * 1e3,
                        close * 1e3,
                    );
                }
            }
        }
    });
}
