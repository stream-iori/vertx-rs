//! Time empty deployments from outside the instance, with one deployment in flight.
use std::time::{Duration, Instant};
use vertx_rs::diagnostics::ThreadingModel;
use vertx_rs::{EventLoopContext, Result, Verticle, Vertx, WorkerContext, WorkerVerticle};

const DEPLOYMENTS: u32 = 100;
const ROUNDS: usize = 7;

pub(super) struct Empty;

impl Verticle for Empty {
    async fn start(&mut self, _: &EventLoopContext) -> Result<()> {
        Ok(())
    }
}

impl WorkerVerticle for Empty {
    async fn start(&mut self, _: &WorkerContext) -> Result<()> {
        Ok(())
    }
}

async fn sample(vertx: &Vertx, model: ThreadingModel) -> [f64; 3] {
    let mut start = Duration::ZERO;
    let mut stop = Duration::ZERO;
    for _ in 0..DEPLOYMENTS {
        let submitted = Instant::now();
        let deployment = match model {
            ThreadingModel::EventLoop => vertx.deploy(Empty).await,
            ThreadingModel::Worker => vertx.deploy_worker(Empty).await,
        }
        .unwrap();
        let ready = Instant::now();
        deployment.stop().await.unwrap();
        let stopped = Instant::now();
        start += ready - submitted;
        stop += stopped - ready;
    }
    assert!(vertx.deployments().is_empty());
    // The cycle median must be computed from paired start/stop times.
    [start, stop, start + stop].map(|time| time.as_secs_f64() * 1e6 / f64::from(DEPLOYMENTS))
}

pub(super) async fn run() {
    let raw = std::env::var_os("VERTX_BENCH_RAW").is_some();
    println!("loops,workers,model,round,start_us,stop_us,cycle_us");
    for threads in [1, 2, 4] {
        let vertx = Vertx::builder()
            .event_loop_threads(threads)
            .worker_threads(threads)
            .build()
            .unwrap();
        for model in [ThreadingModel::EventLoop, ThreadingModel::Worker] {
            sample(&vertx, model).await;
            let mut samples = [[0.; 3]; ROUNDS];
            for (index, row) in samples.iter_mut().enumerate() {
                *row = sample(&vertx, model).await;
                if raw {
                    let [start, stop, cycle] = *row;
                    let round = index + 1;
                    println!(
                        "{threads},{threads},{model:?},{round},{start:.3},{stop:.3},{cycle:.3}"
                    );
                }
            }
            let [start, stop, cycle] = [0, 1, 2].map(|column| {
                let mut values = samples.map(|row| row[column]);
                values.sort_unstable_by(f64::total_cmp);
                values[ROUNDS / 2]
            });
            println!("{threads},{threads},{model:?},median,{start:.3},{stop:.3},{cycle:.3}");
        }
        vertx.close().await.unwrap();
    }
}
