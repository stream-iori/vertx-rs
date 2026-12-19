use super::{VertxError, poison, retain_failure};

#[test]
fn lock_failure_keeps_original_cause() {
    let lock = std::sync::Mutex::new(());
    poison(&lock);
    let failure = lock
        .lock()
        .map_err(|_| VertxError::LockPoisoned {
            component: "deployments",
        })
        .unwrap_err();
    assert_eq!(failure.kind(), "lock_poisoned");
    assert!(failure.to_string().contains("deployments"));
    let mut outcome = Err(VertxError::TaskCancelled);
    retain_failure(&mut outcome, failure);
    assert!(matches!(
        outcome,
        Err(VertxError::LifecycleFailed { cause, cleanup })
            if matches!(*cause, VertxError::TaskCancelled)
                && matches!(cleanup.as_slice(), [VertxError::LockPoisoned { component: "deployments" }])
    ));
}

#[test]
fn aggregation_moves_the_original_error_and_preserves_cleanup_order() {
    let address = String::from("orders");
    let original = address.as_ptr();
    let mut outcome = Ok(());
    retain_failure(&mut outcome, VertxError::NoConsumer(address));
    retain_failure(&mut outcome, VertxError::ReplyClosed);
    retain_failure(&mut outcome, VertxError::TaskCancelled);

    let Err(VertxError::LifecycleFailed { cause, cleanup }) = outcome else {
        panic!("expected both cleanup failures");
    };
    let VertxError::NoConsumer(address) = *cause else {
        panic!("lost the original routing error");
    };
    assert_eq!(address.as_ptr(), original, "aggregation copied the address");
    assert!(matches!(
        cleanup.as_slice(),
        [VertxError::ReplyClosed, VertxError::TaskCancelled]
    ));
}

#[test]
fn repeated_poison_reports_are_deduplicated_by_component() {
    let deployments = VertxError::LockPoisoned {
        component: "deployments",
    };
    let tasks = VertxError::LockPoisoned {
        component: "work_scope",
    };
    let mut outcome = Err(deployments.clone());
    retain_failure(&mut outcome, deployments.clone());
    assert!(matches!(outcome, Err(VertxError::LockPoisoned { .. })));
    retain_failure(&mut outcome, tasks.clone());
    retain_failure(&mut outcome, deployments);
    retain_failure(&mut outcome, tasks);
    let Err(VertxError::LifecycleFailed { cause, cleanup }) = outcome else {
        panic!("expected two distinct poisoned components");
    };
    assert!(matches!(
        *cause,
        VertxError::LockPoisoned {
            component: "deployments"
        }
    ));
    assert!(matches!(
        cleanup.as_slice(),
        [VertxError::LockPoisoned {
            component: "work_scope"
        }]
    ));
}
