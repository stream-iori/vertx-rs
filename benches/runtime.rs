//! Measures managed task admission (including EventBus commands), snapshots, and cleanup.

use std::hint::black_box;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, watch};
use vertx_rs::{
    DiagnosticsOptions, RequestAddress, Result, ShutdownOptions, TaskHandle, Verticle, Vertx,
    VertxRuntime,
};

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
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let address = ControlAddress::new(&self.address);
        let instance = vertx.clone();
        let (ready, wait) = (self.ready.clone(), self.wait.clone());
        let (sampling, churn) = (self.sampling.clone(), self.churn.clone());
        vertx
            .event_bus()
            .request_consumer(&address)?
            .handler(move |request| {
                let handles = match *request.body() {
                    Command::StartTasks(count) => (0..count)
                        .map(|_| {
                            let mut wait = wait.clone();
                            let ready = ready.clone();
                            instance.spawn_local(async move {
                                ready.add_permits(1);
                                wait.wait_for(|released| *released).await.unwrap();
                                Ok(())
                            })
                        })
                        .collect::<Result<Vec<_>>>()?,
                    Command::StartSampling => {
                        let sampling = sampling.clone();
                        let churn = churn.clone();
                        let task = instance.spawn_local(async move {
                            sampling.add_permits(1);
                            while churn.load(Ordering::Relaxed) {
                                tokio::task::yield_now().await;
                            }
                            Ok(())
                        })?;
                        vec![task]
                    }
                };
                request.reply(handles)
            })?;
        Ok(())
    }
}

async fn sample(loops: usize, enabled: bool, tasks: usize) -> [Duration; 4] {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(loops)
        .worker_threads(1)
        .shutdown_options(ShutdownOptions {
            task_drain_grace: Duration::from_secs(5),
        })
        .diagnostics(DiagnosticsOptions {
            enabled,
            ..DiagnosticsOptions::default()
        })
        .build()
        .unwrap();
    let vertx = runtime.vertx();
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

    let bus = vertx.event_bus();
    let addresses: Vec<_> = routes
        .iter()
        .map(|route| ControlAddress::new(route))
        .collect();
    let started = Instant::now();
    let commands = addresses.iter().enumerate().map(|(index, address)| {
        let count = tasks / loops + usize::from(index < tasks % loops);
        bus.request(address, Command::StartTasks(count))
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
        .map(|address| bus.request(address, Command::StartSampling));
    let sampling_tasks = futures::future::try_join_all(commands).await.unwrap();
    sampling
        .acquire_many(loops.try_into().unwrap())
        .await
        .unwrap()
        .forget();
    let started = Instant::now();
    for _ in 0..SNAPSHOTS {
        black_box(vertx.diagnostics());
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
    runtime.close().await.unwrap();
    [submit, snapshot, cleanup, started.elapsed()]
}

fn main() {
    if cfg!(debug_assertions) {
        return;
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        println!("loops,diagnostics,tasks,submit_ms,snapshot_us,cleanup_ms,stop_close_ms");
        for loops in [1, 2] {
            for enabled in [false, true] {
                for tasks in [1_000, 10_000] {
                    let mut measurements = [[Duration::ZERO; SAMPLES]; 4];
                    for round in 0..(WARMUPS + SAMPLES) {
                        let values = tokio::time::timeout(
                            Duration::from_secs(30),
                            sample(loops, enabled, tasks),
                        )
                        .await
                        .unwrap();
                        if round >= WARMUPS {
                            for (results, value) in measurements.iter_mut().zip(values) {
                                results[round - WARMUPS] = value;
                            }
                        }
                    }
                    let [submit, snapshot, cleanup, close] = measurements.map(|mut values| {
                        values.sort_unstable();
                        values[SAMPLES / 2].as_secs_f64()
                    });
                    println!(
                        "{loops},{enabled},{tasks},{:.3},{:.3},{:.3},{:.3}",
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
