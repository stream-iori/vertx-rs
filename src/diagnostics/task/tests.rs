use super::{Diagnostics, TaskStage};
use crate::{ContextId, DiagnosticsOptions, TaskId};
use futures::task::{ArcWake, waker};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::Relaxed;

#[derive(Default)]
struct Probe(AtomicUsize);

impl ArcWake for Probe {
    fn wake_by_ref(this: &Arc<Self>) {
        this.0.fetch_add(1, Relaxed);
    }
}

#[test]
fn reuses_equivalent_wakers_and_forwards_old_wakes_without_reviving_a_task() {
    let diag = Diagnostics::new(1, DiagnosticsOptions::default().with_task_details(true));
    let mut record = diag.task(TaskId::next(), ContextId(1), None, TaskStage::Ready);
    let first = Arc::new(Probe::default());
    let second = Arc::new(Probe::default());
    let original = waker(first.clone());
    record.stage(TaskStage::Polling);
    let old = record.waker(&original).unwrap();
    assert!(old.will_wake(&record.waker(&original).unwrap()));
    let new = record.waker(&waker(second.clone())).unwrap();
    assert!(!old.will_wake(&new));
    let cross = old.clone();
    std::thread::spawn(move || cross.wake()).join().unwrap();
    record.pending();
    new.wake_by_ref();
    let snapshot = diag.snapshot();
    assert_eq!(snapshot.tasks[0].stage, TaskStage::Ready);
    assert_eq!(first.0.load(Relaxed), 1);
    assert_eq!(second.0.load(Relaxed), 1);
    drop(new);
    record.finish();
    assert_eq!(Arc::strong_count(&second), 1);
    old.wake();
    assert_eq!(first.0.load(Relaxed), 2);
    let snapshot = diag.snapshot();
    assert_eq!(snapshot.active_tasks, 0);
    assert!(snapshot.tasks.is_empty());
}

#[tokio::test]
async fn poisoned_diagnostics_do_not_block_requests_or_runtime_close() {
    use crate::eventbus::RequestAddress;
    const PING: RequestAddress<(), i32> = RequestAddress::new("ping");
    let vertx = crate::Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()
        .unwrap();
    crate::error::poison(&vertx.inner.services.diagnostics.state);
    struct Ping;
    impl crate::Verticle for Ping {
        async fn start(&mut self, ctx: &crate::EventLoopContext) -> crate::Result<()> {
            ctx.vertx()
                .event_bus()
                .consumer(&PING)?
                .register(|request| request.reply(42))?;
            Ok(())
        }
    }
    let deployment = vertx.deploy(Ping).await.unwrap();
    assert_eq!(vertx.event_bus().request(&PING, ()).await.unwrap(), 42);
    deployment.stop().await.unwrap();
    vertx.close().await.unwrap();
    let snapshot = vertx.diagnostics_snapshot();
    assert_eq!(snapshot.active_tasks, 0);
    assert_eq!(snapshot.close_stage, crate::diagnostics::CloseStage::Closed);
}

#[test]
fn poisoned_diagnostics_skip_details_but_finish_and_forward_wakes() {
    let diag = Diagnostics::new(1, DiagnosticsOptions::default().with_task_details(true));
    let mut record = diag.task(TaskId::next(), ContextId(1), None, TaskStage::Ready);
    let probe = Arc::new(Probe::default());
    let wake = record.waker(&waker(probe.clone())).unwrap();
    crate::error::poison(record.stage.as_ref().unwrap());
    assert!(diag.snapshot().tasks.is_empty());
    crate::error::poison(&diag.state);
    record.stage(TaskStage::Polling);
    record.pending();
    wake.wake();
    assert_eq!(probe.0.load(Relaxed), 1);
    record.finish();
    assert_eq!(diag.snapshot().active_tasks, 0);
    assert!(diag.cleanup_registry().tasks.is_empty());
}

#[test]
fn only_tasks_with_a_detail_slot_wrap_the_executor_waker() {
    for options in [
        DiagnosticsOptions::default(),
        DiagnosticsOptions::default().with_enabled(false),
        DiagnosticsOptions::default()
            .with_task_details(true)
            .with_max_task_details(0),
    ] {
        let diag = Diagnostics::new(1, options);
        let mut record = diag.task(TaskId::next(), ContextId(1), None, TaskStage::Ready);
        let original = waker(Arc::new(Probe::default()));
        assert!(record.waker(&original).is_none());
        assert!(record.stage.is_none() && record.cached.is_none());
        assert_eq!(
            diag.snapshot().active_tasks,
            usize::from(diag.options.enabled())
        );
        record.finish();
        assert_eq!(diag.snapshot().active_tasks, 0);
    }
}
