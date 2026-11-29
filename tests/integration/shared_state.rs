//! Supported ownership patterns for local and cross-Verticle state.

use super::support::{local, vx};
use rstest::rstest;
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use vertx_rs::{RequestAddress, Vertx};

#[rstest]
#[tokio::test]
async fn rc_refcell_shared_state_across_tasks(vx: Vertx) {
    const PUT: RequestAddress<u32, ()> = RequestAddress::new("put");
    const GET: RequestAddress<(), usize> = RequestAddress::new("get");
    vx.deploy(|| {
        local(|vertx| async move {
            let values = Rc::new(RefCell::new(Vec::<u32>::new()));
            let writer = values.clone();
            let bus = vertx.event_bus();
            let mut put = bus.consumer(&PUT)?;
            let mut get = bus.consumer(&GET)?;
            vertx.spawn_local(async move {
                while let Some(env) = put.recv().await? {
                    writer.borrow_mut().push(*env.body());
                    env.reply(())?;
                }
                Ok(())
            })?;
            vertx.spawn_local(async move {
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
    vx.event_bus().request(&PUT, 1).await.unwrap();
    assert_eq!(vx.event_bus().request(&GET, ()).await.unwrap(), 1);
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn rc_cell_shared_scalar_across_tasks(vx: Vertx) {
    const PUT: RequestAddress<u32, ()> = RequestAddress::new("put");
    const GET: RequestAddress<(), u32> = RequestAddress::new("get");
    vx.deploy(|| {
        local(|vertx| async move {
            let value = Rc::new(Cell::new(0u32));
            let writer = value.clone();
            let bus = vertx.event_bus();
            let mut put = bus.consumer(&PUT)?;
            let mut get = bus.consumer(&GET)?;
            vertx.spawn_local(async move {
                while let Some(env) = put.recv().await? {
                    writer.set(*env.body());
                    env.reply(())?;
                }
                Ok(())
            })?;
            vertx.spawn_local(async move {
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
    vx.event_bus().request(&PUT, 42).await.unwrap();
    assert_eq!(vx.event_bus().request(&GET, ()).await.unwrap(), 42);
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn arc_atomic_counter_shared_across_verticles(vx: Vertx) {
    const COUNT: RequestAddress<(), usize> = RequestAddress::new("count");
    let count = Arc::new(AtomicUsize::new(0));
    for _ in 0..3 {
        let count = count.clone();
        vx.deploy(move || {
            local(move |vertx| async move {
                let mut inbox = vertx.event_bus().consumer(&COUNT)?;
                vertx.spawn_local(async move {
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
        assert_eq!(vx.event_bus().request(&COUNT, ()).await.unwrap(), n);
    }
    vx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn arc_immutable_snapshot_shared_across_verticles(vx: Vertx) {
    const SNAPSHOT: RequestAddress<(), Vec<i32>> = RequestAddress::new("snapshot");
    let snapshot = Arc::new(vec![1, 2, 3]);
    for _ in 0..2 {
        let snapshot = snapshot.clone();
        vx.deploy(move || {
            local(move |vertx| async move {
                let mut inbox = vertx.event_bus().consumer(&SNAPSHOT)?;
                vertx.spawn_local(async move {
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
        vx.event_bus().request(&SNAPSHOT, ()).await.unwrap(),
        vec![1, 2, 3]
    );
    vx.close().await.unwrap();
}
