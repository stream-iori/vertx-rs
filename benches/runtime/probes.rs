//! Isolate wake/driver costs from task creation. Dispatch measures submission
//! to first poll, not time spent waiting for the user's I/O.
use super::*;
use tokio::net::UdpSocket;
use tokio::time::{MissedTickBehavior, interval};

#[derive(Clone, Copy, Debug)]
enum Work {
    Wake,
    Timer,
    Io,
}

async fn socket() -> UdpSocket {
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    socket.connect(socket.local_addr().unwrap()).await.unwrap();
    socket
}

async fn ping(socket: &UdpSocket, value: u8) {
    assert_eq!(socket.send(&[value]).await.unwrap(), 1);
    let mut buf = [0; 1];
    assert_eq!(socket.recv(&mut buf).await.unwrap(), 1);
    assert_eq!(buf[0], value);
}

async fn drive(loops: usize, options: DiagnosticsOptions, work: Work) -> f64 {
    let runtime = VertxRuntime::builder()
        .event_loop_threads(loops)
        .worker_threads(1)
        .diagnostics(options)
        .build()
        .unwrap();
    let (go, wait) = watch::channel(false);
    let barrier = Arc::new(Semaphore::new(0));
    let n = match work {
        Work::Wake => 10_000,
        Work::Timer => 16,
        Work::Io => 500,
    };
    // Retain clones only in the allocation process. Some profilers compact
    // adjacent alloc/free pairs even with stack history enabled.
    let profile = std::env::var_os("VERTX_BENCH_PROFILE").is_some();
    let mut tasks = Vec::new();
    for _ in 0..loops {
        let ready = barrier.clone();
        let mut wait = wait.clone();
        tasks.push(
            runtime
                .vertx()
                .spawn(async move {
                    let io = if matches!(work, Work::Io) {
                        Some(socket().await)
                    } else {
                        None
                    };
                    let mut retained = Vec::new();
                    ready.add_permits(1);
                    wait.changed().await.unwrap();
                    for i in 0..n {
                        match work {
                            Work::Wake => {
                                let mut first = true;
                                std::future::poll_fn(|cx| {
                                    if std::mem::take(&mut first) {
                                        if profile {
                                            retained.push(cx.waker().clone());
                                        }
                                        cx.waker().wake_by_ref();
                                        std::task::Poll::Pending
                                    } else {
                                        std::task::Poll::Ready(())
                                    }
                                })
                                .await;
                            }
                            Work::Timer => tokio::time::sleep(Duration::from_millis(1)).await,
                            Work::Io => ping(io.as_ref().unwrap(), i as u8).await,
                        }
                    }
                    n
                })
                .unwrap(),
        );
    }
    barrier.acquire_many(loops as u32).await.unwrap().forget();
    let start = Instant::now();
    go.send_replace(true);
    for task in tasks {
        assert_eq!(task.await.unwrap(), n);
    }
    let rate = (loops * n) as f64 / start.elapsed().as_secs_f64();
    runtime.close().await.unwrap();
    rate
}

pub(super) async fn drivers() {
    if std::env::var_os("VERTX_BENCH_PROFILE").is_some() {
        drive(1, DiagnosticsOptions::default(), Work::Wake).await;
        super::support::profile_pause();
        return;
    }
    println!("loops,mode,work,per_s,min,max");
    for loops in [1, 2, 4] {
        for (mode, options) in modes() {
            for work in [Work::Wake, Work::Timer, Work::Io] {
                let mut samples = [0.; SAMPLES];
                for i in 0..WARMUPS + SAMPLES {
                    let rate = drive(loops, options.clone(), work).await;
                    if i >= WARMUPS {
                        samples[i - WARMUPS] = rate;
                    }
                }
                if std::env::var_os("VERTX_BENCH_RAW").is_some() {
                    println!("{loops}/{mode}/{work:?} per_s={samples:?}");
                }
                samples.sort_unstable_by(f64::total_cmp);
                println!(
                    "{loops},{mode},{work:?},{:.0},{:.0},{:.0}",
                    samples[SAMPLES / 2],
                    samples[0],
                    samples[SAMPLES - 1]
                );
            }
        }
    }
}

pub(super) async fn dispatch(producers: usize, burst: usize, close_early: bool) {
    const N: usize = 10_000;
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .shutdown_options(ShutdownOptions::default().with_task_drain_timeout(Duration::ZERO))
        .build()
        .unwrap();
    let context_handle = runtime.vertx().new_context().unwrap();
    let (ready, started) = tokio::sync::oneshot::channel();
    let running = Arc::new(AtomicBool::new(true));
    let flag = running.clone();
    let monitor = context_handle
        .spawn(async move {
            let io = socket().await;
            let mut timer = interval(Duration::from_millis(1));
            timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
            timer.tick().await;
            ready.send(()).unwrap();
            let mut jitter = Duration::ZERO;
            let mut ticks = 0;
            while flag.load(Ordering::Relaxed) {
                jitter = jitter.max(timer.tick().await.elapsed());
                ping(&io, ticks as u8).await;
                ticks += 1;
            }
            (ticks, jitter)
        })
        .unwrap();
    started.await.unwrap();
    let start = Instant::now();
    let mut senders = Vec::new();
    for _ in 0..producers {
        let context_handle = context_handle.clone();
        senders.push(std::thread::spawn(move || {
            let mut jobs = Vec::new();
            for i in 0..N / producers {
                let submit = Instant::now();
                jobs.push(
                    context_handle
                        .spawn(async move { (i, submit.elapsed()) })
                        .unwrap(),
                );
                if (i + 1) % burst == 0 && burst < N {
                    std::thread::sleep(Duration::from_micros(100));
                }
            }
            jobs
        }));
    }
    let batches: Vec<_> = senders.into_iter().map(|t| t.join().unwrap()).collect();
    let mut delays = Vec::new();
    let closing = close_early.then(|| {
        let start = Instant::now();
        runtime.begin_close().unwrap();
        start
    });
    for jobs in batches {
        for (i, task) in jobs.into_iter().enumerate() {
            match task.await {
                Ok((id, delay)) => {
                    assert_eq!(id, i);
                    delays.push(delay);
                }
                Err(vertx_rs::task::JoinError::Cancelled) if close_early => (),
                Err(e) => panic!("{e}"),
            }
        }
    }
    let elapsed = start.elapsed();
    running.store(false, Ordering::Relaxed);
    let (ticks, jitter) = match monitor.await {
        Ok(out) => out,
        Err(vertx_rs::task::JoinError::Cancelled) if close_early => (0, Duration::ZERO),
        Err(e) => panic!("{e}"),
    };
    let closing = closing.unwrap_or_else(Instant::now);
    runtime.close().await.unwrap();
    let closed = closing.elapsed();
    assert_eq!(runtime.vertx().diagnostics_snapshot().active_tasks, 0);
    if !close_early {
        assert_eq!(delays.len(), N);
        assert!(ticks > 0);
    }
    delays.sort_unstable();
    let [p50, p95, p99] = [50, 95, 99].map(|p| {
        delays
            .get(p * delays.len() / 100)
            .copied()
            .unwrap_or_default()
            .as_micros()
    });
    println!(
        "producers={producers} burst={burst} shutdown={close_early} completed={} per_s={:.0} p50_us={p50} p95_us={p95} p99_us={p99} io_ticks={ticks} jitter_us={} close_us={}",
        delays.len(),
        delays.len() as f64 / elapsed.as_secs_f64(),
        jitter.as_micros(),
        closed.as_micros()
    );
}
