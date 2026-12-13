//! Supported ownership patterns for local and cross-Verticle state.

use super::support::{local, runtime};
use rstest::rstest;
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use vertx_rs::{VertxRuntime, eventbus::RequestAddress};

#[rstest]
#[tokio::test]
async fn rc_refcell_shared_state_across_tasks(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const PUT: RequestAddress<u32, ()> = RequestAddress::new("put");
    const GET: RequestAddress<(), usize> = RequestAddress::new("get");
    vertx
        .deploy(local(|ctx| async move {
            let values = Rc::new(RefCell::new(Vec::<u32>::new()));
            let writer = values.clone();
            ctx.vertx().event_bus().on_request_local(&PUT, move |env| {
                writer.borrow_mut().push(*env.body());
                env.reply(())
            })?;
            ctx.vertx()
                .event_bus()
                .on_request_local(&GET, move |request| {
                    let n = values.borrow().len();
                    request.reply(n)
                })?;
            Ok(())
        }))
        .await
        .unwrap();
    vertx.event_bus().request(&PUT, 1).await.unwrap();
    assert_eq!(vertx.event_bus().request(&GET, ()).await.unwrap(), 1);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn rc_cell_shared_scalar_across_tasks(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const PUT: RequestAddress<u32, ()> = RequestAddress::new("put");
    const GET: RequestAddress<(), u32> = RequestAddress::new("get");
    vertx
        .deploy(local(|ctx| async move {
            let value = Rc::new(Cell::new(0u32));
            let writer = value.clone();
            ctx.vertx().event_bus().on_request_local(&PUT, move |env| {
                writer.set(*env.body());
                env.reply(())
            })?;
            ctx.vertx()
                .event_bus()
                .on_request_local(&GET, move |request| request.reply(value.get()))?;
            Ok(())
        }))
        .await
        .unwrap();
    vertx.event_bus().request(&PUT, 42).await.unwrap();
    assert_eq!(vertx.event_bus().request(&GET, ()).await.unwrap(), 42);
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn arc_atomic_counter_shared_across_verticles(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const COUNT: RequestAddress<(), usize> = RequestAddress::new("count");
    let count = Arc::new(AtomicUsize::new(0));
    for _ in 0..3 {
        let count = count.clone();
        vertx
            .deploy(local(move |ctx| async move {
                ctx.vertx().event_bus().on_request(&COUNT, move |request| {
                    let n = count.fetch_add(1, Ordering::SeqCst) + 1;
                    request.reply(n)
                })?;
                Ok(())
            }))
            .await
            .unwrap();
    }
    for n in 1..=9 {
        assert_eq!(vertx.event_bus().request(&COUNT, ()).await.unwrap(), n);
    }
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn arc_immutable_snapshot_shared_across_verticles(runtime: VertxRuntime) {
    let vertx = runtime.vertx();
    const SNAPSHOT: RequestAddress<(), Vec<i32>> = RequestAddress::new("snapshot");
    let snapshot = Arc::new(vec![1, 2, 3]);
    for _ in 0..2 {
        let snapshot = snapshot.clone();
        vertx
            .deploy(local(move |ctx| async move {
                ctx.vertx()
                    .event_bus()
                    .on_request(&SNAPSHOT, move |request| {
                        let values = (*snapshot).clone();
                        request.reply(values)
                    })?;
                Ok(())
            }))
            .await
            .unwrap();
    }
    assert_eq!(
        vertx.event_bus().request(&SNAPSHOT, ()).await.unwrap(),
        vec![1, 2, 3]
    );
    runtime.close().await.unwrap();
}
