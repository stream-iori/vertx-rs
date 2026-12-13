use super::{DeploymentId, TaskId, WorkScope};
use crate::ManagedTask;
use crate::task::TaskControl;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::oneshot;

#[derive(Default)]
struct AbortProbe(AtomicBool);

impl TaskControl for AbortProbe {
    fn abort(&self) {
        self.0.store(true, Ordering::Relaxed);
    }

    fn is_finished(&self) -> bool {
        false
    }
}

#[rstest::rstest]
#[case::cooperative(Duration::from_secs(2))]
#[case::immediate(Duration::ZERO)]
#[tokio::test(start_paused = true)]
async fn draining_honors_grace_and_waits_for_task_exit(#[case] grace: Duration) {
    let scope = Arc::new(WorkScope::instance());
    let id = TaskId::next();
    let registration = scope.register_task(id).unwrap();
    let probe = Arc::new(AbortProbe::default());
    let task = ManagedTask::<()>::from_channel(id, oneshot::channel().1, probe.clone());
    scope.attach_task(id, task.abort_handle());
    scope.request_stop();

    let drain = scope.drain_tasks(grace);
    tokio::pin!(drain);
    assert!(futures::poll!(&mut drain).is_pending());
    if !grace.is_zero() {
        let tick = Duration::from_millis(1);
        tokio::time::advance(grace - tick).await;
        assert!(futures::poll!(&mut drain).is_pending());
        assert!(!probe.0.load(Ordering::Relaxed));
        tokio::time::advance(2 * tick).await;
        assert!(futures::poll!(&mut drain).is_pending());
    }
    assert!(probe.0.load(Ordering::Relaxed));

    drop(registration);
    drain.await;
}

#[test]
fn instance_closure_reaches_deployment_admission_before_cancellation() {
    let instance = WorkScope::instance();
    let deployment = instance.deployment(DeploymentId::next());
    assert!(instance.close_instance_admission());
    assert!(!instance.close_instance_admission());
    assert!(!deployment.cancel.is_cancelled());
    assert!(matches!(
        instance.admit(),
        Err(crate::VertxError::VertxClosed)
    ));
    assert!(matches!(
        deployment.admit(),
        Err(crate::VertxError::VertxClosed)
    ));
    assert!(!deployment.try_mark_running());
    assert!(deployment.admit_blocking(true).is_err());

    deployment.request_stop();
    assert!(deployment.admit_blocking(false).is_err());
    assert!(deployment.admit_blocking(true).is_ok());
}

#[tokio::test(start_paused = true)]
async fn draining_aborts_a_late_handle_but_ignores_completed_tasks() {
    let scope = Arc::new(WorkScope::instance().deployment(DeploymentId::next()));
    let pending = TaskId::next();
    let finished = TaskId::next();
    let registration = scope.register_task(pending).unwrap();
    drop(scope.register_task(finished).unwrap());
    scope.request_stop();
    let grace = Duration::from_secs(2);
    let drain = scope.drain_tasks(grace);
    tokio::pin!(drain);
    assert!(futures::poll!(&mut drain).is_pending());
    tokio::time::advance(grace).await;
    assert!(futures::poll!(&mut drain).is_pending());

    let pending_probe = Arc::new(AbortProbe::default());
    let pending_handle =
        ManagedTask::<()>::from_channel(pending, oneshot::channel().1, pending_probe.clone());
    scope.attach_task(pending, pending_handle.abort_handle());
    assert!(pending_probe.0.load(Ordering::Relaxed));

    let finished_probe = Arc::new(AbortProbe::default());
    let finished_handle =
        ManagedTask::<()>::from_channel(finished, oneshot::channel().1, finished_probe.clone());
    scope.attach_task(finished, finished_handle.abort_handle());
    assert!(!finished_probe.0.load(Ordering::Relaxed));
    drop(registration);
    drain.await;
}
