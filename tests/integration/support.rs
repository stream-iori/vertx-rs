use rstest::fixture;
use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, mpsc, oneshot};
use vertx_rs::deployment::Deployment;
use vertx_rs::diagnostics::ExecutionInfo;
use vertx_rs::eventbus::{ConsumerBuilder, Message, RequestAddress, Subscription};
use vertx_rs::runtime::ShutdownOptions;
use vertx_rs::{Result, Verticle, Vertx, VertxError, WorkerVerticle};

#[fixture]
pub(super) fn vertx() -> Vertx {
    vertx_builder().build().unwrap()
}

fn vertx_builder() -> vertx_rs::runtime::VertxBuilder {
    Vertx::builder()
        .event_loop_threads(2)
        .worker_threads(2)
        .default_blocking_pool(vertx_rs::runtime::BlockingPoolOptions::new(2, 128))
        .shutdown_options(
            ShutdownOptions::default().with_task_drain_timeout(Duration::from_millis(250)),
        )
}

// Only tests need a record of every call, including its active Context.
pub(super) fn reporting_vertx() -> (Vertx, mpsc::UnboundedReceiver<(ExecutionInfo, VertxError)>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let vertx = vertx_builder()
        .exception_handler(move |event| {
            let error = event.error;
            let _ = tx.send((ExecutionInfo::current().unwrap(), error.clone()));
        })
        .build()
        .unwrap();
    (vertx, rx)
}

type Observed<T> = (Subscription, mpsc::UnboundedReceiver<Message<T>>);

pub(super) async fn call_on_context<T: Send + 'static>(
    vertx: &Vertx,
    callback: impl FnOnce(vertx_rs::EventLoopContext) -> Result<T> + Send + 'static,
) -> Result<T> {
    let (report, result) = oneshot::channel();
    vertx.spawn(async move {
        report
            .send(vertx_rs::EventLoopContext::try_current().and_then(callback))
            .ok();
    })?;
    result
        .await
        .expect("context callback should report a result")
}

pub(super) fn observe<T: Send + 'static>(
    consumer: ConsumerBuilder<Message<T>>,
    gate: Option<Arc<Semaphore>>,
) -> Result<Observed<T>> {
    let (sent, received) = mpsc::unbounded_channel();
    let task = consumer.register(move |message| {
        sent.send(message).ok();
        let gate = gate.clone();
        async move {
            if let Some(gate) = gate {
                gate.acquire().await.expect("test gate is open").forget();
            }
            Ok(())
        }
    })?;
    Ok((task, received))
}

pub(super) async fn observe_on_instance<T: Send + 'static>(
    vertx: &Vertx,
    address: &vertx_rs::eventbus::MessageAddress<'_, T>,
    options: vertx_rs::eventbus::ConsumerOptions,
    gate: Option<Arc<Semaphore>>,
) -> Observed<T> {
    let name = address.address().to_owned();
    call_on_context(vertx, move |ctx| {
        observe(
            ctx.vertx()
                .event_bus()
                .consumer(&vertx_rs::eventbus::MessageAddress::new(&name))?
                .options(options),
            gate,
        )
    })
    .await
    .unwrap()
}

/// Gates a test body on running in a child that the parent can stop on deadlock.
pub(super) fn in_test_subprocess(name: &str) -> bool {
    const CHILD_TEST: &str = "VERTX_RS_CHILD_TEST";
    if std::env::var(CHILD_TEST).as_deref() == Ok(name) {
        return true;
    }
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name, "--nocapture"])
        .env(CHILD_TEST, name)
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success(), "child test {name} failed: {status}");
            return false;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            child.wait().unwrap();
            panic!("child test {name} did not complete in five seconds");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

pub(super) fn report_on_thread_exit(report: oneshot::Sender<()>) {
    struct ThreadExit(Option<oneshot::Sender<()>>);
    impl Drop for ThreadExit {
        fn drop(&mut self) {
            self.0
                .take()
                .expect("one exit signal per thread")
                .send(())
                .ok();
        }
    }
    thread_local! {
        static EXIT: std::cell::RefCell<Option<ThreadExit>> = const { std::cell::RefCell::new(None) };
    }
    EXIT.with(|slot| {
        assert!(
            slot.borrow_mut()
                .replace(ThreadExit(Some(report)))
                .is_none()
        )
    });
}

pub(super) struct Local<F>(Option<F>);

pub(super) fn local<F, Fut>(f: F) -> Local<F>
where
    F: FnOnce(vertx_rs::EventLoopContext) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    Local(Some(f))
}
impl<F, Fut> Verticle for Local<F>
where
    F: FnOnce(vertx_rs::EventLoopContext) -> Fut + 'static,
    Fut: Future<Output = Result<()>> + 'static,
{
    async fn start(&mut self, _ctx: &vertx_rs::EventLoopContext) -> Result<()> {
        self.0.take().unwrap()(vertx_rs::EventLoopContext::try_current()?).await
    }
}

pub(super) struct Worker<F>(Option<F>);

pub(super) fn worker<F, Fut>(f: F) -> Worker<F>
where
    F: FnOnce(vertx_rs::WorkerContext) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    Worker(Some(f))
}
impl<F, Fut> WorkerVerticle for Worker<F>
where
    F: FnOnce(vertx_rs::WorkerContext) -> Fut + Send + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    async fn start(&mut self, _ctx: &vertx_rs::WorkerContext) -> Result<()> {
        self.0.take().unwrap()(vertx_rs::WorkerContext::try_current()?).await
    }
}

pub(super) async fn start_local<T, F, Fut>(vertx: &Vertx, setup: F) -> (Deployment, T)
where
    T: Send + 'static,
    F: FnOnce(vertx_rs::EventLoopContext) -> Fut + Send + 'static,
    Fut: Future<Output = Result<T>> + 'static,
{
    let (report, output) = oneshot::channel();
    let deployment = vertx
        .deploy(local(move |ctx| async move {
            let value = setup(ctx).await?;
            report.send(value).map_err(|_| VertxError::ReplyClosed)
        }))
        .await
        .unwrap();
    (deployment, output.await.unwrap())
}

pub(super) async fn capture(vertx: &Vertx) -> (Deployment, ExecutionInfo) {
    let (tx, rx) = oneshot::channel();
    let deployment = vertx
        .deploy(local(move |_| async move {
            tx.send(ExecutionInfo::current().expect("managed start"))
                .ok();
            Ok(())
        }))
        .await
        .unwrap();
    (deployment, rx.await.unwrap())
}

pub(super) async fn echo(
    vertx: &Vertx,
    address: &'static RequestAddress<'static, String, String>,
) -> Deployment {
    vertx
        .deploy(local(move |ctx| async move {
            ctx.vertx()
                .event_bus()
                .consumer(address)?
                .register(|request| {
                    let (body, reply_sender) = request.into_body_and_reply();
                    reply_sender.send(body)
                })?;
            Ok(())
        }))
        .await
        .unwrap()
}

pub(super) async fn capture_worker(vertx: &Vertx) -> (Deployment, ExecutionInfo) {
    let (tx, rx) = oneshot::channel();
    let deployment = vertx
        .deploy_worker(worker(move |_| async move {
            tx.send(ExecutionInfo::current().expect("managed start"))
                .ok();
            Ok(())
        }))
        .await
        .unwrap();
    (deployment, rx.await.unwrap())
}

#[derive(Clone, Default)]
pub(super) struct TraceOutput(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for TraceOutput {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl tracing_subscriber::fmt::MakeWriter<'_> for TraceOutput {
    type Writer = Self;
    fn make_writer(&self) -> Self {
        self.clone()
    }
}

impl TraceOutput {
    pub(super) fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
    pub(super) fn dispatch(&self) -> tracing::Dispatch {
        // Keep two dispatchers registered so tracing-core checks callsite
        // interest against registered subscribers. Its single-dispatcher fast
        // path can cache Never if a parallel test first visits a callsite
        // without a thread-local default. This dispatcher is never installed.
        static INACTIVE: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
        INACTIVE.get_or_init(|| {
            tracing::Dispatch::new(
                tracing_subscriber::fmt()
                    .with_max_level(tracing_subscriber::filter::LevelFilter::OFF)
                    .with_writer(std::io::sink)
                    .finish(),
            )
        });
        tracing::Dispatch::new(
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::TRACE)
                .with_ansi(false)
                .without_time()
                .with_writer(self.clone())
                .finish(),
        )
    }
}

#[derive(Default)]
pub(super) struct PipeProbe {
    pub(super) calls: Mutex<Vec<&'static str>>,
    pub(super) values: Mutex<Vec<u32>>,
    pub(super) ready: std::sync::atomic::AtomicBool,
    pub(super) wake: Mutex<Option<std::task::Waker>>,
}

pub(super) struct ProbeSink {
    pub(super) probe: Arc<PipeProbe>,
    pub(super) fail: Option<&'static str>,
    pub(super) fail_close: bool,
    pub(super) closed: bool,
    pub(super) flush_gate: Option<oneshot::Receiver<()>>,
    pub(super) close_gate: Option<oneshot::Receiver<()>>,
}

impl ProbeSink {
    pub(super) fn new(probe: Arc<PipeProbe>) -> Self {
        Self {
            probe,
            fail: None,
            fail_close: false,
            closed: false,
            flush_gate: None,
            close_gate: None,
        }
    }
}

impl futures::Sink<u32> for ProbeSink {
    type Error = VertxError;
    fn poll_ready(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<()>> {
        if self.fail == Some("ready") {
            return std::task::Poll::Ready(Err(VertxError::other("ready")));
        }
        if self.closed {
            return std::task::Poll::Ready(Err(VertxError::other("closed")));
        }
        if self.probe.ready.load(Ordering::SeqCst) {
            std::task::Poll::Ready(Ok(()))
        } else {
            *self.probe.wake.lock().unwrap() = Some(cx.waker().clone());
            std::task::Poll::Pending
        }
    }
    fn start_send(self: std::pin::Pin<&mut Self>, value: u32) -> Result<()> {
        if self.fail == Some("write") {
            return Err(VertxError::other("write"));
        }
        self.probe.values.lock().unwrap().push(value);
        Ok(())
    }
    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<()>> {
        if let Some(gate) = &mut self.flush_gate {
            if std::pin::Pin::new(gate).poll(cx).is_pending() {
                return std::task::Poll::Pending;
            }
            self.flush_gate = None;
        }
        self.probe.calls.lock().unwrap().push("flush");
        std::task::Poll::Ready(if self.fail == Some("flush") {
            Err(VertxError::other("flush"))
        } else {
            Ok(())
        })
    }
    fn poll_close(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<()>> {
        if let Some(gate) = &mut self.close_gate {
            if std::pin::Pin::new(gate).poll(cx).is_pending() {
                return std::task::Poll::Pending;
            }
            self.close_gate = None;
        }
        self.closed = true;
        self.probe.calls.lock().unwrap().push("close");
        std::task::Poll::Ready(if self.fail_close {
            Err(VertxError::other("close"))
        } else {
            Ok(())
        })
    }
}
