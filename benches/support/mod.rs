//! Optional process-wide controls for profiling single benchmark scenarios.
use std::time::Duration;

pub fn subscriber() {
    use tracing::Level;
    let level = match std::env::var("VERTX_BENCH_LOG").as_deref() {
        Ok("warn") => Level::WARN,
        Ok("debug") => Level::DEBUG,
        Err(_) => return,
        Ok(value) => panic!("unknown VERTX_BENCH_LOG={value}"),
    };
    tracing_subscriber::fmt()
        .with_max_level(level)
        .with_writer(std::io::sink)
        .init();
}

pub fn profile_pause() {
    // Let an external profiler attach after timing and runtime shutdown.
    println!("profile complete pid={}", std::process::id());
    std::thread::sleep(Duration::from_secs(5));
}
