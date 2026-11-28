//! Supported ownership patterns for local and cross-Verticle state.

use super::support::{local, vx};
use rstest::rstest;
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use vertx_rs::{Vertx, managed};

#[rstest]
#[tokio::test]
async fn rc_refcell_shared_state_across_tasks(vx: Vertx) {
    vx.deploy(|| {
        local(|| async move {
            let values = Rc::new(RefCell::new(Vec::<u32>::new()));
            let writer = values.clone();
            let bus = managed::event_bus()?;
            let mut put = bus.consumer::<u32>("put")?;
            let mut get = bus.consumer::<()>("get")?;
            managed::spawn_local(async move {
                while let Some(env) = put.recv().await? {
                    writer.borrow_mut().push(*env.body());
                    env.reply(())?;
                }
                Ok(())
            })?;
            managed::spawn_local(async move {
                while let Some(env) = get.recv().await? {
                    let n = values.borrow().len();
                    env.reply(n)?;
                }
                Ok(())
            })?;
            Ok(())
        })
    })
    .await
    .unwrap();
    vx.event_bus()
        .unwrap()
        .request::<_, ()>("put", 1u32)
        .await
        .unwrap();
    assert_eq!(
        vx.event_bus()
            .unwrap()
            .request::<_, usize>("get", ())
            .await
            .unwrap(),
        1
    );
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn rc_cell_shared_scalar_across_tasks(vx: Vertx) {
    vx.deploy(|| {
        local(|| async move {
            let value = Rc::new(Cell::new(0u32));
            let writer = value.clone();
            let bus = managed::event_bus()?;
            let mut put = bus.consumer::<u32>("put")?;
            let mut get = bus.consumer::<()>("get")?;
            managed::spawn_local(async move {
                while let Some(env) = put.recv().await? {
                    writer.set(*env.body());
                    env.reply(())?;
                }
                Ok(())
            })?;
            managed::spawn_local(async move {
                while let Some(env) = get.recv().await? {
                    env.reply(value.get())?;
                }
                Ok(())
            })?;
            Ok(())
        })
    })
    .await
    .unwrap();
    vx.event_bus()
        .unwrap()
        .request::<_, ()>("put", 42u32)
        .await
        .unwrap();
    assert_eq!(
        vx.event_bus()
            .unwrap()
            .request::<_, u32>("get", ())
            .await
            .unwrap(),
        42
    );
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn arc_atomic_counter_shared_across_verticles(vx: Vertx) {
    let count = Arc::new(AtomicUsize::new(0));
    for _ in 0..3 {
        let count = count.clone();
        vx.deploy(move || {
            local(move || async move {
                let mut inbox = managed::event_bus()?.consumer::<()>("count")?;
                managed::spawn_local(async move {
                    while let Some(env) = inbox.recv().await? {
                        let n = count.fetch_add(1, Ordering::SeqCst) + 1;
                        env.reply(n)?;
                    }
                    Ok(())
                })?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }
    for n in 1..=9 {
        assert_eq!(
            vx.event_bus()
                .unwrap()
                .request::<_, usize>("count", ())
                .await
                .unwrap(),
            n
        );
    }
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn arc_immutable_snapshot_shared_across_verticles(vx: Vertx) {
    let snapshot = Arc::new(vec![1, 2, 3]);
    for _ in 0..2 {
        let snapshot = snapshot.clone();
        vx.deploy(move || {
            local(move || async move {
                let mut inbox = managed::event_bus()?.consumer::<()>("snapshot")?;
                managed::spawn_local(async move {
                    while let Some(env) = inbox.recv().await? {
                        let values = (*snapshot).clone();
                        env.reply(values)?;
                    }
                    Ok(())
                })?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }
    assert_eq!(
        vx.event_bus()
            .unwrap()
            .request::<_, Vec<i32>>("snapshot", ())
            .await
            .unwrap(),
        vec![1, 2, 3]
    );
    vx.close().await.unwrap();
}
