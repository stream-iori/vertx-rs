use super::{
    CloseStage, DeploymentName, DeploymentScope, DeploymentStage, Diagnostics, DiagnosticsOptions,
};
use crate::diagnostics::TaskStage;
use crate::scope::WorkScope;
use crate::{ContextId, DeploymentId, TaskId};

#[test]
fn poison_hides_existing_details_rejects_new_samples_and_still_retires_owners() {
    let options = DiagnosticsOptions::default()
        .with_task_details(true)
        .with_queue_details(true);
    let diagnostics = Diagnostics::new(1, options);
    let instance = WorkScope::instance();
    let deployment = DeploymentScope::new(
        DeploymentId::next(),
        &instance,
        DeploymentName::new("first", None),
    );
    diagnostics.record_deployment(&deployment, DeploymentStage::Running);
    diagnostics.consumer(1);
    let _queue = diagnostics
        .register_queue(1, "first", 4, None, None)
        .unwrap();
    let task = diagnostics.task(TaskId::next(), ContextId(1), None, TaskStage::Ready);
    let before = diagnostics.snapshot();
    assert_eq!(before.tasks.len(), 1);
    assert_eq!(before.queues.len(), 1);
    assert_eq!(before.deployments.len(), 1);

    crate::error::poison(&diagnostics.state);
    let second = DeploymentScope::new(
        DeploymentId::next(),
        &instance,
        DeploymentName::new("second", None),
    );
    diagnostics.record_deployment(&second, DeploymentStage::Starting);
    diagnostics.close_stage(CloseStage::Draining);
    diagnostics.consumer(1);
    assert!(
        diagnostics
            .register_queue(2, "second", 4, None, None)
            .is_none()
    );
    let next = diagnostics.task(TaskId::next(), ContextId(2), None, TaskStage::Ready);
    diagnostics.timeout();
    let snapshot = diagnostics.snapshot();
    assert!(snapshot.enabled);
    assert!(snapshot.deployments.is_empty());
    assert!(snapshot.queues.is_empty() && snapshot.queue_details_truncated);
    assert!(snapshot.tasks.is_empty() && snapshot.task_details_truncated);
    assert_eq!(snapshot.active_consumers, 0);
    assert_eq!(snapshot.active_tasks, 2);
    assert_eq!(snapshot.request_timeouts, 1);
    assert_eq!(snapshot.close_stage, CloseStage::Disabled);

    drop(task);
    diagnostics.unregister_queue(1);
    diagnostics.record_deployment(&deployment, DeploymentStage::Stopped);
    {
        let state = diagnostics.cleanup_registry();
        assert!(state.deployments.is_empty());
        assert!(state.queues.is_empty());
        assert!(state.tasks.is_empty());
        assert_eq!(state.active_consumers, 1);
        assert_eq!(state.close_stage, CloseStage::Running);
    }
    drop(next);
    assert_eq!(diagnostics.snapshot().active_tasks, 0);
    assert!(diagnostics.try_registry().is_none());
}
