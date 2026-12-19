//! End-to-end operation costs. Task and blocking cases submit a batch before joining.
#[path = "execution/deployment.rs"]
mod deployment;
mod support;
#[path = "execution/worker.rs"]
mod worker;
use std::time::Instant;
use vertx_rs::eventbus::MessageAddress;
use vertx_rs::runtime::BlockingPoolOptions;
use vertx_rs::{EventLoopContext, Result, Verticle, Vertx, VertxError};

const N: usize = 2000;
const FAIL: MessageAddress<usize> = MessageAddress::new("execution.fail");

struct FailedCallbacks(Option<tokio::sync::oneshot::Sender<usize>>);

impl Verticle for FailedCallbacks {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        // Measure capture and delivery without timing terminal output.
        ctx.set_exception_handler(|_| {})?;
        let mut done = self.0.take();
        let mut processed = 0;
        ctx.vertx()
            .event_bus()
            .consumer(&FAIL)?
            .register(move |message| {
                if message.into_body() == N {
                    done.take().unwrap().send(processed).unwrap();
                    return Ok(());
                }
                processed += 1;
                Err(VertxError::other("expected"))
            })?;
        Ok(())
    }
}

async fn sample(loops: usize, workers: usize) -> [f64; 6] {
    let vertx = Vertx::builder()
        .event_loop_threads(loops)
        .worker_threads(workers)
        .default_blocking_pool(BlockingPoolOptions::new(workers, N))
        .blocking_pool(
            "writer",
            BlockingPoolOptions::new(workers, N).with_ordered(true),
        )
        .build()
        .unwrap();
    let context_handle = vertx.new_context().unwrap();
    let writer = context_handle.blocking_executor("writer").unwrap();
    let mut result = [0.; 6];
    for (kind, time) in result[..4].iter_mut().enumerate() {
        let now = Instant::now();
        let tasks: Vec<_> = (0..N)
            .map(|i| {
                match kind {
                    0 => vertx.spawn(async move { i }),
                    1 => context_handle.spawn(async move { i }),
                    2 => context_handle.spawn_blocking(move || i),
                    _ => writer.spawn(move || i),
                }
                .unwrap()
            })
            .collect();
        for (i, task) in tasks.into_iter().enumerate() {
            assert_eq!(task.await.unwrap(), i);
        }
        *time = now.elapsed().as_secs_f64() * 1e6 / N as f64;
    }
    let now = Instant::now();
    for _ in 0..100 {
        vertx
            .deploy(deployment::Empty)
            .await
            .unwrap()
            .stop()
            .await
            .unwrap();
    }
    result[4] = now.elapsed().as_secs_f64() * 1e6 / 100.;
    // Serial delivery makes the sentinel a barrier after all N failed callbacks.
    let (done, finished) = tokio::sync::oneshot::channel();
    vertx.deploy(FailedCallbacks(Some(done))).await.unwrap();
    let event_bus = vertx.event_bus();
    let now = Instant::now();
    for i in 0..N {
        event_bus.send(&FAIL, i).await.unwrap();
    }
    event_bus.send(&FAIL, N).await.unwrap();
    assert_eq!(finished.await.unwrap(), N);
    result[5] = now.elapsed().as_secs_f64() * 1e6 / N as f64;
    vertx.close().await.unwrap();
    result
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    if cfg!(debug_assertions) {
        return;
    }
    if let Ok(kind) = std::env::var("VERTX_BENCH_PROFILE") {
        support::subscriber();
        profile(&kind).await;
        support::profile_pause();
        return;
    }
    if std::env::args().any(|arg| arg == "worker") {
        return worker::run().await;
    }
    if std::env::args().any(|arg| arg == "deployment") {
        return deployment::run().await;
    }
    println!(
        "loops,workers,instance_us,scope_us,blocking_us,ordered_us,deploy_stop_us,error_message_us"
    );
    for (loops, workers) in [(1, 1), (2, 2), (4, 4)] {
        sample(loops, workers).await;
        let mut times = [[0.; 7]; 6];
        for i in 0..7 {
            for (row, value) in times.iter_mut().zip(sample(loops, workers).await) {
                row[i] = value;
            }
        }
        if std::env::var_os("VERTX_BENCH_RAW").is_some() {
            println!("{loops}/{workers} {times:?}");
        }
        print!("{loops},{workers}");
        for mut row in times {
            row.sort_unstable_by(f64::total_cmp);
            print!(",{:.3}", row[3]);
        }
        println!();
    }
}

// One path per process so allocation stacks can be attributed to the caller.
async fn profile(kind: &str) {
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .default_blocking_pool(BlockingPoolOptions::new(1, N))
        .blocking_pool("writer", BlockingPoolOptions::new(1, N).with_ordered(true))
        .build()
        .unwrap();
    let context_handle = vertx.new_context().unwrap();
    let writer = context_handle.blocking_executor("writer").unwrap();
    let jobs: Vec<_> = if kind == "local" {
        vertx
            .spawn(async {
                let ctx = vertx_rs::EventLoopContext::try_current().unwrap();
                (0..N)
                    .map(|i| ctx.spawn(async move { i }).unwrap())
                    .collect()
            })
            .unwrap()
            .await
            .unwrap()
    } else {
        (0..N)
            .map(|i| {
                match kind {
                    "instance" => vertx.spawn(async move { i }),
                    "scope" => context_handle.spawn(async move { i }),
                    "blocking" => context_handle.spawn_blocking(move || i),
                    "ordered" => writer.spawn(move || i),
                    _ => panic!("unknown task profile {kind}"),
                }
                .unwrap()
            })
            .collect()
    };
    for (i, job) in jobs.into_iter().enumerate() {
        assert_eq!(job.await.unwrap(), i);
    }
    vertx.close().await.unwrap();
}
