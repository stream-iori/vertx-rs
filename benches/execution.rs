//! End-to-end operation costs. Task and blocking cases submit a batch before joining.
use std::time::Instant;
use vertx_rs::{VertxError, VertxRuntime, diagnostics::ErrorSource, eventbus::MessageAddress};

const N: usize = 2000;
const FAIL: MessageAddress<usize> = MessageAddress::new("execution.fail");

async fn sample(loops: usize, workers: usize) -> [f64; 6] {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(loops)
        .worker_threads(workers)
        .error_capacity(N)
        .build()
        .unwrap();
    let mut events = runtime.take_error_events().unwrap();
    let vx = runtime.vertx();
    let scope = vx.task_scope().unwrap();
    let mut result = [0.; 6];
    for (kind, time) in result[..4].iter_mut().enumerate() {
        let now = Instant::now();
        let tasks: Vec<_> = (0..N)
            .map(|i| {
                match kind {
                    0 => vx.spawn(async move { i }),
                    1 => scope.spawn(async move { i }),
                    2 => scope.spawn_blocking(move || i),
                    _ => scope.spawn_blocking_ordered(move || i),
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
        vx.deploy_fn(async |_| Ok(()))
            .await
            .unwrap()
            .stop()
            .await
            .unwrap();
    }
    result[4] = now.elapsed().as_secs_f64() * 1e6 / 100.;
    vx.deploy_fn(async |ctx| {
        ctx.consumer(&FAIL)?
            .handler(|_| Err(VertxError::Other("expected".into())))?;
        Ok(())
    })
    .await
    .unwrap();
    let bus = vx.event_bus();
    let now = Instant::now();
    for i in 0..N {
        bus.send(&FAIL, i).await.unwrap();
    }
    for _ in 0..N {
        assert_eq!(events.recv().await.unwrap().source, ErrorSource::Message);
    }
    result[5] = now.elapsed().as_secs_f64() * 1e6 / N as f64;
    runtime.close().await.unwrap();
    assert_eq!(vx.diagnostics().dropped_error_events, 0);
    result
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    if cfg!(debug_assertions) {
        return;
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
        print!("{loops},{workers}");
        for mut row in times {
            row.sort_unstable_by(f64::total_cmp);
            print!(",{:.3}", row[3]);
        }
        println!();
    }
}
